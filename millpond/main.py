import logging
import os
import random
import signal
import sys
import time
import uuid
from collections.abc import Iterable
from importlib.metadata import PackageNotFoundError, version

import pyarrow as pa
import pyarrow.compute as pc
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from millpond import (
    arrow_converter,
    backpressure,
    config,
    consumer,
    include_values,
    logging_config,
    metrics,
    server,
    staged,
)
from millpond import (
    recovery as recovery_mod,
)
from millpond import sink as sink_mod

log = logging.getLogger(__name__)

_LAG_SAMPLE_INTERVAL_S = 60.0  # how often to query watermark offsets for lag metrics
_HEARTBEAT_INTERVAL_S = 60.0  # periodic log when idle (well under 480s liveness timeout)
# Longest a single consume() may block. record_poll() runs only after consume
# returns, and server.health marks the process dead at max_poll_age_s=480 —
# so a consume timeout derived from a large FLUSH_INTERVAL_MS (e.g. 10min)
# would starve the liveness probe on a quiet topic and SIGKILL the pod.
# 60s also keeps the idle heartbeat cadence honest.
_CONSUME_MAX_BLOCK_S = 60.0


def _consume_timeout(remaining: float) -> float:
    """Consume timeout for the main loop: the time left until the flush
    interval fires, floored at 0.1s so we always poll, capped at
    _CONSUME_MAX_BLOCK_S so liveness (record_poll) and the idle heartbeat
    keep running on a quiet topic. Flush triggers are re-checked every
    loop iteration, so the cap never delays a flush."""
    return min(max(remaining, 0.1), _CONSUME_MAX_BLOCK_S)


_WRITE_MAX_RETRIES = 3
_WRITE_BASE_DELAY_S = 1.0
_COMMIT_MAX_RETRIES = 3
_COMMIT_BASE_DELAY_S = 0.5
# Ceiling on a server-supplied Retry-After. The consume loop is single
# threaded, so a backoff is also a poll gap: server.health marks the
# process dead at max_poll_age_s=480, and record_poll only runs between
# consume() calls. 30s keeps the whole retry ladder well inside that.
_RETRY_AFTER_MAX_S = 30.0
# Upward spread on every backoff step, as a fraction of the step. A
# fleet refused by one 503 otherwise wakes in lockstep and re-forms the
# convoy it was backing off from, on every rung of the ladder. Applied
# upward only, so a server-supplied Retry-After stays a floor.
_RETRY_JITTER = 0.25

# Module-level set tracking which "missing sort fields" patterns we've
# already warned about. Without this, a misconfigured sort against a
# high-volume topic would log once per flush — at production cadence,
# tens of thousands of log lines / hour. The key is the comma-joined
# missing-fields tuple, so distinct misconfigurations still each get
# one warning. Pod restart resets the set (the lifetime tied to the
# process is intentional — operators get a fresh warning on each
# restart, which signals a likely persistent misconfiguration).
_sort_missing_fields_warned: set[str] = set()
# Same dedup, for sort keys whose Arrow type has no usable sort kernel.
_sort_unsortable_warned: set[str] = set()
# Same dedup again, for a filter field pinned `uuid` whose configured values
# are not all UUIDs. Static values are refused at config load, so this only
# fires for a dynamic include-values poll — and the poll keeps serving the
# same bad value, so the condition is permanent and the log would be one line
# per flush carrying the whole values tuple.
#
# Keyed by (field, value count, first bad value) and deliberately NOT by the
# values themselves: an authoritative include-values source rebuilds its list
# on every membership change, so a set keyed on the tuple would retain a full
# copy of every historical set with nothing to evict it — 100 changes at 10k
# team ids is ~80 MiB of dead strings in a 512Mi pod. The count and the first
# offender are what distinguish one report from the next; a new bad value, or
# a changed list size, still gets its own line.
_uuid_filter_values_warned: set[tuple[str, int, str]] = set()

# One-entry memo for the parsed uuid filter values. `_apply_filter` runs per
# CONSUMED batch, so re-parsing the include set each time is per-batch work
# proportional to the set size (~2.3 ms at 10k values) for an input that
# changes at most every few minutes. The include-values source swaps an
# immutable tuple by attribute assignment and static config holds one forever,
# so the common case is the SAME object every call and the identity check in
# `_parse_uuid_filter_values` settles it without walking either tuple.
_uuid_filter_values_memo: tuple | None = None


def _json_text_columns(sink) -> frozenset[str]:
    """The sink's columns whose mixed-type values the converter must
    JSON-serialize rather than `str()`: the hoglake sink's live variant
    columns. Duck-typed like the retry hooks; DuckLake has none."""
    hook = getattr(sink, "json_text_columns", None)
    return frozenset() if hook is None else hook()


def _convert_batch(values: list[bytes], sink=None) -> pa.Table | None:
    """Convert raw message values to Arrow, timing the conversion."""
    t0 = time.monotonic()
    table = arrow_converter.convert(values, json_text_columns=_json_text_columns(sink))
    if table is not None:
        duration = time.monotonic() - t0
        metrics.arrow_conversion_seconds.observe(duration)
    return table


def _convert_staged_batch(values: list[bytes], sink=None) -> pa.Table | None:
    """Convert staged values; any rejection or error holds the batch whole."""
    t0 = time.monotonic()
    try:
        conversion = staged.convert(values, json_text_columns=_json_text_columns(sink))
    except Exception as exc:
        raise staged.StagingConversionHeld(
            f"holding staged conversion of {len(values)} message(s): {type(exc).__name__}"
        ) from exc
    counts = conversion.rejection_counts()
    if counts:
        summary = ", ".join(f"{reason}={count}" for reason, count in sorted(counts.items()))
        raise staged.StagingConversionHeld(
            f"holding staged conversion of {len(values)} message(s): {sum(counts.values())} rejected ({summary})"
        )
    accepted = len(values) - sum(counts.values())
    if conversion.table is None:
        if accepted:
            raise staged.StagingConversionHeld(
                f"holding staged conversion of {len(values)} message(s): "
                f"no converted rows for {accepted} accepted message(s)"
            )
        return None
    if conversion.table.num_rows != accepted:
        raise staged.StagingConversionHeld(
            f"holding staged conversion of {len(values)} message(s): converted "
            f"{conversion.table.num_rows} of {accepted} accepted row(s)"
        )
    metrics.arrow_conversion_seconds.observe(time.monotonic() - t0)
    return conversion.table


class _StagedConversionBuffer:
    """Raw values and deliveries retained until staged conversion succeeds."""

    def __init__(self) -> None:
        self.values: list[bytes] = []
        self.deliveries: list[tuple[str, int, int]] = []

    @property
    def held(self) -> bool:
        return bool(self.values)

    def add(self, value: bytes, topic: str, partition: int, offset: int) -> None:
        self.values.append(value)
        self.deliveries.append((topic, partition, offset))

    def drop_prefix(self, count: int) -> None:
        del self.values[:count]
        del self.deliveries[:count]

    def clear(self) -> None:
        self.values.clear()
        self.deliveries.clear()


def _merge_offsets(offsets: dict[tuple[str, int], tuple[int, int]], deliveries: list[tuple[str, int, int]]) -> None:
    for topic, partition, offset in deliveries:
        key = (topic, partition)
        first, last = offsets.get(key, (offset, offset))
        offsets[key] = (min(first, offset), max(last, offset))


def _merge_offset_ranges(
    offsets: dict[tuple[str, int], tuple[int, int]],
    ranges: dict[tuple[str, int], tuple[int, int]],
) -> None:
    for key, (first, last) in ranges.items():
        existing = offsets.get(key)
        offsets[key] = (first, last) if existing is None else (min(existing[0], first), max(existing[1], last))


def _uuid_identity_bytes(value: object) -> bytes:
    if isinstance(value, uuid.UUID):
        return value.bytes
    if isinstance(value, (bytes, bytearray)) and len(value) == 16:
        return bytes(value)
    if isinstance(value, str):
        return arrow_converter.uuid_bytes(value)
    raise ValueError("not a UUID value")


def _staged_uuid_values_preserved(raw: pa.ChunkedArray, coerced: pa.ChunkedArray) -> bool:
    if raw.type == coerced.type:
        return True
    for original, converted in zip(raw.to_pylist(), coerced.to_pylist(), strict=True):
        if original is None:
            if converted is not None:
                return False
            continue
        if converted is None:
            return False
        if isinstance(original, str):
            try:
                original_bytes = arrow_converter.uuid_bytes(original)
            except ValueError:
                if isinstance(converted, str) and converted == original:
                    continue
                return False
            try:
                converted_bytes = _uuid_identity_bytes(converted)
            except ValueError:
                return False
            if original_bytes != converted_bytes:
                return False
        elif type(original) is not type(converted) or original != converted:
            return False
    return True


def _staged_conversion_chunk_length(values: list[bytes]) -> int:
    """Longest prefix that fits one staged conversion budget.

    Applies the decoded-byte, cumulative JSON-allocation, and projected
    Arrow-field/cell limits together. The first message is always kept so
    an individually oversized payload reaches conversion and holds instead
    of retrying an empty chunk forever.
    """
    byte_budget = staged.MAX_STAGED_DECODED_BYTES
    allocation_budget = staged.MAX_STAGED_JSON_ALLOCATIONS
    field_budget = staged.MAX_STAGED_PROJECTED_FIELDS
    cell_budget = staged.MAX_STAGED_PROJECTED_CELLS
    memory_budget = staged.MAX_STAGED_CONVERSION_MEMORY_BYTES
    total_bytes = 0
    total_allocations = 0
    total_memory = 0
    fields: set[str] = set()
    rows = 0
    for index, raw in enumerate(values):
        decoded = arrow_converter.decode_message_raw(raw)
        if decoded is None:
            size = 0
            allocations = 0
            message_fields: frozenset[str] = frozenset()
            memory_exact = 0
        else:
            size = len(decoded)
            if total_bytes + size > byte_budget:
                return index if index > 0 else 1
            limits = staged._raw_payload_conversion_limits(decoded)
            if limits is None:
                return index if index > 0 else 1
            allocations, message_fields = limits
            # Staged conversion appends the private source-payload digest
            # column before the pending buffer checks its projection budget.
            projected_fields = len(fields | message_fields) + 1
            projected_cells = (rows + 1) * projected_fields
            if (
                total_allocations + allocations > allocation_budget
                or projected_fields > field_budget
                or projected_cells > cell_budget
            ):
                return index if index > 0 else 1
            # The decoded JSON bytes are a lower bound on conversion memory;
            # skip materializing the parsed record when that alone exceeds
            # the budget.
            if total_memory + size > memory_budget:
                return index if index > 0 else 1
            memory_exact = staged._raw_payload_conversion_memory(decoded)
            if total_memory + memory_exact > memory_budget:
                return index if index > 0 else 1
        total_bytes += size
        total_allocations += allocations
        total_memory += memory_exact
        rows += 1
        fields.update(message_fields)
    return len(values)


def _convert_staged_buffer(
    buffer: _StagedConversionBuffer,
    sink,
    cfg: config.Config,
    offsets: dict[tuple[str, int], tuple[int, int]],
    *,
    copy_ids_out: list[str] | None = None,
    deliveries_out: list[tuple[str, int, int]] | None = None,
) -> pa.Table | None:
    """Convert one budget-sized buffered chunk; retain the rest on hold."""
    if copy_ids_out is not None:
        copy_ids_out.clear()
    if deliveries_out is not None:
        deliveries_out.clear()
    if not buffer.values:
        return None
    count = _staged_conversion_chunk_length(buffer.values)
    chunk_values = buffer.values[:count]
    chunk_deliveries = buffer.deliveries[:count]
    table = _convert_staged_batch(chunk_values, sink)
    if table is not None:
        raw_uuid = table.column(staged.EVENT_UUID_COLUMN) if staged.EVENT_UUID_COLUMN in table.column_names else None
        try:
            coerced = _coerce_staged_columns(table, cfg)
        except Exception as exc:
            raise staged.StagingConversionHeld(
                f"holding staged conversion of {len(chunk_values)} message(s): {type(exc).__name__}"
            ) from exc
        if raw_uuid is not None:
            if staged.EVENT_UUID_COLUMN not in coerced.column_names:
                raise staged.StagingConversionHeld(
                    f"holding staged conversion of {len(chunk_values)} message(s): "
                    "typed coercion would erase supplied uuid"
                )
            coerced_uuid = coerced.column(staged.EVENT_UUID_COLUMN)
            if coerced_uuid.null_count > raw_uuid.null_count:
                raise staged.StagingConversionHeld(
                    f"holding staged conversion of {len(chunk_values)} message(s): "
                    "typed coercion would erase supplied uuid"
                )
            if not _staged_uuid_values_preserved(raw_uuid, coerced_uuid):
                raise staged.StagingConversionHeld(
                    f"holding staged conversion of {len(chunk_values)} message(s): "
                    "typed coercion would change supplied uuid"
                )
        table = coerced
        try:
            validated_copy_ids = tuple(staged.StagedSink.row_copy_ids(table))
        except (TypeError, ValueError) as exc:
            raise staged.StagingConversionHeld(
                f"holding staged conversion of {len(chunk_values)} message(s): invalid copy_id"
            ) from exc
        if copy_ids_out is not None:
            copy_ids_out.extend(validated_copy_ids)
        if deliveries_out is not None:
            deliveries_out.extend(chunk_deliveries)
    _merge_offsets(offsets, chunk_deliveries)
    buffer.drop_prefix(count)
    return table


def _staged_receipts_dsn(cfg) -> str | None:
    dsn = getattr(cfg, "clock_receipts_dsn", None)
    return dsn if isinstance(dsn, str) and dsn else None


def _build_sink(cfg: config.Config, *, stream_identity=None):
    """Build the destination sink, wrapping it for staged receipts when configured."""
    sink = sink_mod.make_sink(cfg, stream_identity=stream_identity)
    dsn = _staged_receipts_dsn(cfg)
    if dsn is None:
        return sink
    from millpond.clock_receipts import PostgresClockReceipts

    receipts = PostgresClockReceipts(dsn)
    return staged.StagedSink(sink, receipt_lookup=receipts.lookup)


def _coerce_columns(table: pa.Table, cfg: config.Config) -> pa.Table:
    """Pin `cfg.typed_columns` to their target types after JSON→Arrow conversion.

    Returns the input unchanged when no typed columns are configured. Applied
    right after conversion and before the keep-filter, so the typed columns flow
    through filtering, sorting, table creation, and schema evolution. See
    arrow_converter.coerce_typed_columns for why this is necessary when writing
    into a table with already-typed columns (TIMESTAMPTZ, BIGINT, …).

    The `uuid` target is the one whose Arrow type is an EXTENSION type
    (`pa.uuid()`), and pyarrow's compute kernels do not accept one: both
    downstream stages therefore work on its STORAGE array rather than the
    column — `_apply_filter`/`_apply_drop_filter` compare the 16 raw bytes,
    `_apply_sort` sorts them (see `_sortable_key_projection`). "Flows through"
    is true of a uuid-pinned column only because of those two allowances; it
    is not automatic.
    """
    if cfg.typed_columns is None:
        return table
    if cfg.column_defaults is not None:
        table = arrow_converter.normalize_default_names(table, [name for name, _ in cfg.column_defaults])
    coerced = arrow_converter.coerce_typed_columns(table, cfg.typed_columns)
    if cfg.column_defaults is not None:
        coerced = arrow_converter.fill_column_defaults(coerced, table, cfg.column_defaults)
    return coerced


def _coerce_staged_columns(table: pa.Table, cfg: config.Config) -> pa.Table:
    """Coerce staged batches while preserving private marker columns."""
    if cfg.typed_columns is None:
        return table
    staged_columns = []
    for name in (staged.SOURCE_PAYLOAD_COLUMN, staged.REJECTIONS_COLUMN):
        if name in table.column_names:
            index = table.schema.get_field_index(name)
            staged_columns.append((table.schema.field(index), table.column(index)))
            table = table.drop_columns([name])
    coerced = _coerce_columns(table, cfg)
    for field, column in staged_columns:
        coerced = coerced.append_column(field, column)
    return coerced


def _apply_filter(table: pa.Table, cfg: config.Config, values: tuple[int, ...] | tuple[str, ...] | None) -> pa.Table:
    """Apply the configured keep-filter: drop records whose value in
    `filter_keep_field` is not in `values` (the CURRENT include set from
    the configured IncludeValuesSource — static or polled; passing it
    explicitly per batch is what makes the dynamic source take effect
    without any state on the config object).

    Two reason labels on `records_skipped_total`:
      - `filter_field_missing`: the configured field is absent from this
        batch's schema, null for that row, or the column's Arrow type is
        incompatible with the configured value type (i.e. the column
        exists but the allowlist can't be applied against it — a schema
        anomaly worth tracking distinctly).
      - `filter_excluded`: column present and non-null but value not in
        the configured allowlist. Expected steady-state drop reason.

    Cast direction matters: we cast the (small) value array to the
    column's type, not the (potentially large) column to a fixed type.
    Three things fall out of that:
      1. Schema drift across batches (one batch's `team_id` is `int64`,
         the next is `string` because all values were null upstream) is
         handled by construction — each call evaluates the cast against
         the live column type, not against a type chosen at config load.
      2. The hot path makes one pass over the column (the `table.filter`
         at the end). No `pc.cast(column, ...)`, no `pc.is_null(column)` +
         `pc.invert` + `pc.and_kleene` triple-pass — `pc.is_in` already
         returns null for null inputs, and `column.null_count` is O(1).
      3. A column type that can't accept the configured values at all
         (struct, list, types narrower than the values) raises at the
         single cast site, where we catch it instead of letting it kill
         the consume loop.

    No-op when filter not configured. The drop-direction filter is
    implemented separately in _apply_drop_filter, applied AFTER this one
    (keep ∩ ¬drop).
    """
    if cfg.filter_keep_field is None or values is None:
        return table

    field = cfg.filter_keep_field
    if field not in table.column_names:
        metrics.records_skipped_total.labels(reason="filter_field_missing").inc(len(table))
        return table.slice(0, 0)

    column = table[field]

    # Column-type allowlist. PyArrow's `safe=True` cast happily coerces
    # ints to bool, float, timestamp, date, etc. — every one of which
    # silently produces a semantically-wrong match. Restrict the filter
    # to integer and string columns explicitly so any other column type
    # surfaces as `filter_field_missing` rather than a quiet, wrong match.
    # Bool, float, timestamp, date, decimal, struct, list, map, etc. all
    # land here.
    if column.type == arrow_converter.UUID_TYPE:
        # A uuid-pinned column is an extension type, which the allowlist below
        # would refuse — and refusing an ALLOWLIST field drops the whole batch,
        # silently, every flush. Compare on the storage bytes instead: the
        # filter values are UUID text, `uuid_bytes` turns them into the same 16
        # big-endian bytes the column holds, and `is_in` over the storage array
        # is the identical membership test. Config load refuses a non-UUID
        # filter value for a uuid-pinned field, so a bad value here came from a
        # DYNAMIC include-values poll; it cannot match anything under any
        # encoding, so it is dropped from the allowlist rather than used to
        # condemn the batch — the good values still admit their rows.
        value_array, invalid = _parse_uuid_filter_values(values)
        if invalid:
            _warn_bad_uuid_filter_values(field, values, invalid, "they cannot match and are ignored")
            metrics.errors_total.labels(type="filter_value_invalid").inc()
        if len(value_array) == 0:
            # Nothing on the allowlist is a UUID, so nothing can match. Fail
            # CLOSED, as the allowlist always does — but under its OWN reason,
            # not `filter_field_missing`, which is about the batch's schema and
            # would make a bad include set indistinguishable from a renamed
            # column on the dashboards.
            metrics.records_skipped_total.labels(reason="filter_value_invalid").inc(len(table))
            return table.slice(0, 0)
        return _finish_keep_filter(table, field, _uuid_storage(column), value_array, label=arrow_converter.uuid_text)

    if not (
        pa.types.is_integer(column.type) or pa.types.is_string(column.type) or pa.types.is_large_string(column.type)
    ):
        log.warning(
            "Filter field %r has unsupported type %s; supported types are integer and string. "
            "Treating batch as field-missing.",
            field,
            column.type,
        )
        metrics.records_skipped_total.labels(reason="filter_field_missing").inc(len(table))
        return table.slice(0, 0)

    try:
        # Default safe=True: any overflow or non-coercible source value
        # raises rather than silently producing nulls. Catching here keeps
        # a config-vs-schema mismatch (e.g. int values exceeding an int32
        # column's range, or non-numeric strings against an int column)
        # from crashing the pod.
        value_array = pa.array(values).cast(column.type)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError) as e:
        log.warning(
            "Filter values %r incompatible with column %r type %s (%s); treating batch as field-missing",
            values,
            field,
            column.type,
            e,
        )
        metrics.records_skipped_total.labels(reason="filter_field_missing").inc(len(table))
        return table.slice(0, 0)

    return _finish_keep_filter(table, field, column, value_array)


def _uuid_storage(column):
    """The `fixed_size_binary(16)` storage behind a `pa.uuid()` column.

    Zero copy, and it keeps the null mask — the extension array's validity
    bitmap IS the storage array's, so `null_count` and `is_in`'s null handling
    behave exactly as they do for the column itself.
    """
    combined = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    return combined.storage


def _finish_keep_filter(table: pa.Table, field: str, column, value_array, label=None) -> pa.Table:
    """The keep-filter's shared tail: build the mask, count the two skip
    reasons, return the filtered table. Factored out so the uuid path and the
    integer/string path cannot drift on the accounting.

    `column` is the array the membership test runs against — the table's own
    column for integer/string fields, its STORAGE array for a uuid one.
    `label` is None on the integer/string path, where `filtered[field]` is
    already materialized and `str` is the right rendering; the uuid path passes
    `uuid_text` and pays one extra filter pass over the STORAGE array, because
    `value_counts` has no kernel for the extension type and a bytes repr is not
    a label anybody can match against a UUID.
    """
    # is_in returns null for null inputs; fill_null(False) excludes them
    # from the keep mask. Null rows are counted separately as
    # filter_field_missing below.
    keep_mask = pc.fill_null(pc.is_in(column, value_array), False)
    null_count = column.null_count
    n_original = len(table)
    filtered = table.filter(keep_mask)
    n_excluded = n_original - len(filtered) - null_count

    if null_count > 0:
        metrics.records_skipped_total.labels(reason="filter_field_missing").inc(null_count)
    if n_excluded > 0:
        metrics.records_skipped_total.labels(reason="filter_excluded").inc(n_excluded)
    if len(filtered) > 0:
        # Per-value match counts on the KEPT rows only (bounded by the
        # include set). value_counts is one pass over the minority the filter
        # retained; on the default path that minority is already materialized
        # as `filtered[field]`, so re-filtering `column` would be a second
        # pass over the hot path for nothing.
        counted = column.filter(keep_mask) if label is not None else filtered[field]
        render = label or str
        for chunk in pc.value_counts(counted).to_pylist():
            metrics.filter_matched_total.labels(value=render(chunk["values"])).inc(chunk["counts"])
    return filtered


def _parse_uuid_filter_values(values) -> tuple[pa.Array, tuple]:
    """Split configured filter values into comparable bytes and the rejects.

    Returns `(fixed_size_binary(16) array of the values that ARE UUIDs, tuple
    of the ones that are not)`. A value that is not a UUID cannot match a uuid
    column under any encoding, so it is dropped from the comparison rather
    than used to condemn the whole batch: the allowlist still admits what it
    can, the denylist still denies what it can, and only a set with NO usable
    value left falls back to the filter's failure direction.

    Memoized on the values object (see `_uuid_filter_values_memo`), identity
    first: the include-values source hands back the same immutable tuple every
    batch until the set actually changes, so the hit costs one pointer compare
    rather than a walk of 10k strings.
    """
    global _uuid_filter_values_memo
    memo = _uuid_filter_values_memo
    if memo is not None and (memo[0] is values or memo[0] == values):
        return memo[1], memo[2]
    parsed: list[bytes] = []
    invalid: list = []
    for value in values:
        try:
            parsed.append(arrow_converter.uuid_bytes(value))
        except ValueError:
            invalid.append(value)
    result = (values, pa.array(parsed, type=arrow_converter.UUID_STORAGE_TYPE), tuple(invalid))
    _uuid_filter_values_memo = result
    return result[1], result[2]


def _warn_bad_uuid_filter_values(field: str, values, invalid: tuple, outcome: str) -> None:
    """Warn once per (field, value count, first offender) that some configured
    filter values are not UUIDs.

    The static values are refused at config load, so this is always a dynamic
    include-values poll serving a non-UUID — and the poll keeps serving it, so
    the condition is permanent. One line per flush would be the loudest thing
    in the log for the lifetime of the pod; the counters are the always-on
    signal. See `_uuid_filter_values_warned` for why the key is not the values.
    """
    key = (field, len(values), str(invalid[0]))
    if key in _uuid_filter_values_warned:
        return
    _uuid_filter_values_warned.add(key)
    log.warning(
        "%d of %d filter value(s) for uuid-typed column %r are not UUIDs (first: %r); %s",
        len(invalid),
        len(values),
        field,
        invalid[0],
        outcome,
    )


def _apply_drop_filter(table: pa.Table, cfg: config.Config) -> pa.Table:
    """Apply the drop-direction filter (denylist): drop records whose value
    in `filter_drop_field` is in `filter_drop_values`; keep everything else.
    Runs AFTER the keep-filter — the composed semantics are keep ∩ ¬drop
    (e.g. the CP-driven include set minus an operator blacklist).

    Failure semantics are the OPPOSITE of the keep-filter, deliberately:
    an allowlist that can't evaluate fails closed (dropping the batch is
    the conservative reading of "only deliver what's on the list"), but a
    denylist that can't evaluate fails OPEN — keeping the batch leaks the
    blacklisted minority temporarily, while dropping it would turn a
    schema hiccup into data loss for every tenant. Unevaluable batches
    WARN and pass through unchanged. Null field values are kept for the
    same reason (a null can't match the blacklist).

    Dropped rows count under `records_skipped_total{reason="filter_dropped"}`.
    """
    if cfg.filter_drop_field is None or cfg.filter_drop_values is None:
        return table

    field = cfg.filter_drop_field
    if field not in table.column_names:
        log.warning("Drop-filter field %r missing from batch; keeping batch unchanged (fail-open)", field)
        return table

    column = table[field]
    if column.type == arrow_converter.UUID_TYPE:
        # As in the keep-filter: compare the 16 storage bytes, because the
        # allowlist below refuses an extension type and a denylist that stops
        # denying leaks exactly the rows it exists to remove. Values that are
        # not UUIDs cannot match and are dropped from the denylist; a denylist
        # with none left denies nothing, matching this filter's direction.
        value_array, invalid = _parse_uuid_filter_values(cfg.filter_drop_values)
        if invalid:
            _warn_bad_uuid_filter_values(field, cfg.filter_drop_values, invalid, "they cannot match and are ignored")
            metrics.errors_total.labels(type="filter_value_invalid").inc()
        if len(value_array) == 0:
            # Nothing on the denylist is a UUID, so nothing is denied.
            # Fail-open, as this filter always does.
            return table
        column = _uuid_storage(column)
    elif not (
        pa.types.is_integer(column.type) or pa.types.is_string(column.type) or pa.types.is_large_string(column.type)
    ):
        log.warning(
            "Drop-filter field %r has unsupported type %s; keeping batch unchanged (fail-open)",
            field,
            column.type,
        )
        return table
    else:
        try:
            value_array = pa.array(cfg.filter_drop_values).cast(column.type)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError) as e:
            log.warning(
                "Drop-filter values %r incompatible with column %r type %s (%s); keeping batch unchanged (fail-open)",
                cfg.filter_drop_values,
                field,
                column.type,
                e,
            )
            return table

    # is_in returns false-or-null for null inputs depending on pyarrow
    # version; fill_null(False) normalizes either way, keeping null rows
    # (a null can't match the blacklist — fail-open, see docstring).
    drop_mask = pc.fill_null(pc.is_in(column, value_array), False)
    filtered = table.filter(pc.invert(drop_mask))
    n_dropped = len(table) - len(filtered)
    if n_dropped > 0:
        metrics.records_skipped_total.labels(reason="filter_dropped").inc(n_dropped)
    return filtered


def _sort_indices(table: pa.Table, cfg: config.Config) -> pa.Array | None:
    """Return the ascending sort permutation for `cfg.sort_by`, or None.

    Warnings and skip metrics are emitted here so callers that need the
    permutation itself do not repeat them.
    """
    if cfg.sort_by is None:
        return None

    missing = [f for f in cfg.sort_by if f not in table.column_names]
    if missing:
        key = ",".join(missing)
        if key not in _sort_missing_fields_warned:
            log.warning("Sort field(s) missing from batch schema: %s; skipping sort for affected flushes", missing)
            _sort_missing_fields_warned.add(key)
        metrics.sort_skipped_total.labels(reason="field_missing").inc(len(table))
        return None

    # PyArrow's sort_indices is stable; null_placement defaults to "at_end"
    # which is the sensible default for ascending sort by a key with null
    # values.
    sort_keys = [(field, "ascending") for field in cfg.sort_by]
    try:
        return pc.sort_indices(_sortable_key_projection(table, cfg.sort_by), sort_keys=sort_keys)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError) as e:
        key = ",".join(cfg.sort_by)
        if key not in _sort_unsortable_warned:
            log.warning(
                "Sort field(s) %s have no usable sort kernel (%s); skipping sort for affected flushes",
                cfg.sort_by,
                e,
            )
            _sort_unsortable_warned.add(key)
        metrics.sort_skipped_total.labels(reason="unsortable_type").inc(len(table))
        return None


def _apply_sort(table: pa.Table, cfg: config.Config) -> pa.Table:
    """Sort the consolidated batch by `cfg.sort_by` (ascending) before write.

    Returns the input unchanged when sort is unconfigured or when one or
    more sort fields are missing from the batch schema. In the missing-
    field case:
      - Log a warning *once per distinct missing-fields pattern* (the
        pod-lifetime dedup guards against per-flush log floods at
        production cadence).
      - Increment `sort_skipped_total{reason="field_missing"}` by the
        record count so operators can detect missing-field sort gaps
        from metrics alone.

    A sort key whose Arrow type has no sort kernel is the third skip case
    (`sort_skipped_total{reason="unsortable_type"}`). Extension types are
    handled before it rather than by it: `MILLPOND_TYPED_COLUMNS=<c>:uuid`
    makes a column `pa.uuid()`, for which pyarrow raises "Sorting not
    supported for type extension<arrow.uuid>" — so the key columns are
    replaced by their STORAGE arrays for the duration of the sort. The
    storage of `pa.uuid()` is `fixed_size_binary(16)` holding the UUID's
    big-endian bytes, which sorts bytewise and therefore in exactly the same
    order as the canonical text; the indices come back positional and apply
    unchanged to the original table. The `unsortable_type` arm stays as the
    backstop for a type with neither a kernel nor sortable storage — a flush
    that loses its layout improvement, never one that dies with its offsets
    uncommitted.

    Apply order matters: this runs in `_flush()` after `pa.concat_tables`
    consolidates the pending buffer but before `sink.write()`. Sink-side
    partition columns (computed by the ducklake extension) are not yet
    present and so are not in scope for the sort, which is by design —
    operators specify sort keys against the source schema, not the
    lake's derived columns.
    """
    indices = _sort_indices(table, cfg)
    if indices is None:
        return table
    return table.take(indices)


def _sortable_key_projection(table: pa.Table, sort_by: tuple[str, ...]) -> pa.Table:
    """`table` with every extension-typed sort key replaced by its storage.

    Only the key columns are touched and only for the `sort_indices` call —
    the indices it returns are positional, so the caller still takes from the
    untouched table and the batch reaches the sink with its declared types
    intact. Returns the input itself when no key is an extension type.
    """
    columns = None
    for name in sort_by:
        column = table[name]
        if not isinstance(column.type, pa.BaseExtensionType):
            continue
        if columns is None:
            columns = {n: table[n] for n in table.column_names}
        combined = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
        columns[name] = combined.storage
    if columns is None:
        return table
    return pa.table(columns)


def _is_commit_contention(exc: BaseException) -> bool:
    """Detect DuckLake catalog-write contention from the exception text.

    DuckLake's commit loop retries up to ducklake_max_retry_count times
    on PK collisions and serialization conflicts; if that budget is
    exhausted the surfaced exception carries either an explicit
    "maximum retry count" sentinel (DuckLake-emitted) or the underlying
    duplicate-key / serialization-failure text bubbled up from
    Postgres. Anything else (S3 timeout, schema-evolution race,
    OOM, etc.) is classed as plain write_retry.

    Keep the substrings stable — they label a metric that an alert
    may key on. Strings are sourced from:
      - DuckLake: src/storage/ducklake_transaction_state.cpp:1748
        "Exceeded the maximum retry count of ..."
      - Postgres (libpq): "duplicate key value violates unique constraint"
      - Postgres (libpq): "could not serialize access"
      - DuckLake conflict checker (ducklake_transaction_state.cpp
        ConflictCheck): "Transaction conflict - attempting to ..." — a
        hard-abort (can_retry=false) after a concurrent snapshot's change
        token, e.g. a drop-partitions catalog write ending files under an
        in-flight insert. Absorbed by the retry below on a fresh baseline.
    """
    msg = str(exc)
    return (
        "maximum retry count" in msg
        or "duplicate key value" in msg
        or "could not serialize access" in msg
        or "Transaction conflict" in msg
    )


def _classify_write_error(exc: BaseException, destination: str = "ducklake") -> str:
    """errors_total label for a failed write attempt.

    Hoglake commit conflicts are typed: pyhoglake's CommitConflictError
    carries `retryable=True` on the class (the server's OCC 409 —
    refresh the baseline and retry). Checked duck-typed by module name
    so main.py never imports the hoglake backend for a ducklake-only
    deployment.

    DuckLake contention stays the string-matching classifier
    (_is_commit_contention), GATED BY DESTINATION: those substrings are
    generic Postgres/DuckLake wording, and a hoglake failure is free to
    contain any of them (the hoglake control plane is a Postgres-backed
    service too, so a 500 can carry "duplicate key value" straight
    through). Labeling that `ducklake_commit_contention` would fire a
    DuckLake alert from a pod that has no DuckLake. Everything else is a
    plain write_retry.

    A sink exception may name its own label as `errors_total_type`
    (HoglakeSink's `IdlessFilesLiveError`: an add_column refused because
    the table holds a live file without field ids). Read duck-typed for the same reason as
    the pyhoglake check, and first, because it is the most specific.
    """
    label = getattr(exc, "errors_total_type", None)
    if isinstance(label, str):
        return label
    if getattr(exc, "retryable", None) is True and type(exc).__module__.startswith("pyhoglake"):
        return "hoglake_commit_contention"
    if destination == "ducklake" and _is_commit_contention(exc):
        return "ducklake_commit_contention"
    return "write_retry"


def _write_retry_budget(sink) -> tuple[int, float]:
    """(max attempts, base backoff) for this sink.

    The DuckLake defaults are 3 attempts / 1s base — inherited from a
    backend that carries its OWN inner commit-retry loop
    (`ducklake_max_retry_count`, default 100 here), so the outer three
    attempts were never the real budget. Hoglake has no inner loop: the
    pyhoglake client issues one request and raises. A sink may therefore
    publish its own budget via `write_retry_budget()`; sinks that don't
    keep the historical values.
    """
    budget = getattr(sink, "write_retry_budget", None)
    if budget is None:
        return _WRITE_MAX_RETRIES, _WRITE_BASE_DELAY_S
    return budget()


def _retry_delay(sink, attempt: int, base: float) -> float:
    """Exponential backoff, FLOORED by a server-supplied Retry-After and
    spread by jitter.

    Hoglake's commit admission control answers 503 with `Retry-After`;
    the server knows how long the queue actually is and our doubling
    curve does not. A sink may expose the last hint via
    `retry_after_hint()` (seconds, or None).

    The hint is a floor, not a replacement. Hoglake's hint is the
    hardcoded string "1", so letting it REPLACE the curve collapsed the
    whole ladder to one-second steps: eight attempts against a convoyed
    catalog, spent in about eight seconds, then a crash — which adds a
    cold pod to the convoy it was backing off from. Taking the larger of
    the two keeps the exponential shape under sustained backpressure and
    still never returns before the server asked to be asked again.

    Jitter is added upward (never below the floor) so that a fleet of
    pods refused by the same 503 does not wake in lockstep and re-form
    the convoy on every rung. It applies to BOTH destinations, which is a
    behaviour change to the deployed DuckLake path and an intended one:
    DuckLake pods contend for the same Postgres catalog commit lock and
    have the same lockstep problem, and the cost is bounded — its ladder
    becomes 3.75s of backoff at worst instead of 3s, under the same
    ceiling. A second, hoglake-only curve would be two things to keep in
    step for a spread of 25%. See the retry table in README.md.

    Both are clamped to _RETRY_AFTER_MAX_S: the consume loop is single
    threaded, so a backoff is also a poll gap, and a misbehaving or
    hostile header must not park it past the liveness deadline.
    """
    delay = min(base * (2**attempt), _RETRY_AFTER_MAX_S)
    hint = getattr(sink, "retry_after_hint", None)
    if hint is not None:
        seconds = hint()
        if seconds is not None:
            delay = max(delay, min(float(seconds), _RETRY_AFTER_MAX_S))
    return min(delay + random.uniform(0.0, delay * _RETRY_JITTER), _RETRY_AFTER_MAX_S)


# Set on an exception `_write_with_retry` re-raised as permanent (the
# sink's `is_retryable` said no). main()'s shutdown path reads it to skip
# the `final` flush: that flush re-writes the same pending batch, which
# the sink has already judged cannot succeed, so it would only repeat
# the refusal (and its log line and error count) before the crash.
_PERMANENT_WRITE_ATTR = "_millpond_write_permanent"


class _AmbiguousCommitReconciled(Exception):
    """A later refusal lost its prepared request; a receipt proved it committed."""


def _is_permanent_write_failure(exc: BaseException | None) -> bool:
    return exc is not None and getattr(exc, _PERMANENT_WRITE_ATTR, False) is True


def _mark_permanent_write_failure(exc: BaseException) -> None:
    try:
        setattr(exc, _PERMANENT_WRITE_ATTR, True)
    except AttributeError:
        pass  # an exception type with __slots__: the final flush just runs


def _final_flush_decision(pending_records: int, loop_error: BaseException | None, started: bool) -> str:
    """What main()'s shutdown path does with the pending buffer:
    `none` (nothing pending, or startup never got a sink and consumer),
    `skip` (the loop died on a permanent write failure of this very
    batch), or `flush`."""
    if pending_records <= 0:
        return "none"
    if _is_permanent_write_failure(loop_error):
        return "skip"
    return "flush" if started else "none"


# How long a held flush waits before it is attempted again (`_FlushHold`).
# Each attempt is a cache refresh and a fresh write: for the hoglake
# sink, one metadata-only table read and, while the hold lasts, one
# refused ALTER. Short
# enough that a fix an operator applies is picked up within half a
# minute, long enough that a hold lasting hours costs the catalog two
# cheap requests a minute per pod. Well under the consume loop's
# liveness budget, which a hold never touches: the loop keeps polling.
_HOLD_RECHECK_S = 30.0


class _FlushHold:
    """The main loop's state while the sink holds a flush (`sink.FlushHeld`).

    A hold is neither a retry nor a crash. The pending batch stays in
    memory with its offsets uncommitted; every assigned partition is
    PAUSED so the buffer does not grow while nothing drains it; the loop
    keeps calling `consume()` (which returns nothing for paused
    partitions) so `server.health` sees polls and the consumer keeps
    serving librdkafka's callbacks; and every `_HOLD_RECHECK_S` the same
    flush is attempted again after a cache refresh (the sink's
    `refresh_for_held_retry()`, else `reset_caches()`). The first
    attempt the sink accepts commits the offsets as any flush does and
    `release()` resumes consumption.

    `release()` re-seeks every paused partition explicitly rather than
    trusting where librdkafka resumes fetching: a partition with rows in
    the flush that just landed seeks to its committed offset (`last + 1`),
    and one without seeks to the position it had when it was paused —
    nothing was consumed from it since. Either way the next record read is
    the first one this process has not handled, whatever pause purged
    from the fetch queue. A failure to pause, resume or seek is raised:
    the loop dies, and the restart replays from the committed offsets,
    which is always safe.
    """

    def __init__(self, recheck_s: float = _HOLD_RECHECK_S) -> None:
        self._recheck_s = recheck_s
        self._until: float | None = None
        self._since: float | None = None
        self._reason: str | None = None
        self._paused: list = []
        self._positions: dict[tuple[str, int], int] = {}

    @property
    def active(self) -> bool:
        return self._until is not None

    def blocks(self, now: float) -> bool:
        """True while a held flush must not be attempted yet."""
        return self._until is not None and now < self._until

    def wait_s(self, now: float) -> float | None:
        """Seconds until the next attempt, or None when nothing is held."""
        return None if self._until is None else max(self._until - now, 0.0)

    def enter(self, kafka, held: BaseException, now: float) -> None:
        """Record a held attempt: pause on the first, re-arm on every one."""
        reason = getattr(held, "hold_reason", "unspecified")
        if self._until is None:
            self._paused = list(kafka.assignment())
            if self._paused:
                self._positions = {
                    (tp.topic, tp.partition): tp.offset for tp in kafka.position(self._paused) if tp.offset >= 0
                }
                kafka.pause(self._paused)
            self._since = now
            log.error(
                "Flush held (reason=%s): %s. Offsets are NOT committed and consumption is paused on %d "
                "partition(s); the same flush is attempted again every %.0fs and resumes on its own once "
                "it is accepted",
                reason,
                held,
                len(self._paused),
                self._recheck_s,
            )
        else:
            log.warning(
                "Flush still held (reason=%s, held for %.0fs): %s; next attempt in %.0fs",
                reason,
                now - (self._since or now),
                held,
                self._recheck_s,
            )
        if self._reason is not None and self._reason != reason:
            metrics.flush_held.labels(reason=self._reason).set(0)
        metrics.flush_held.labels(reason=reason).set(1)
        self._reason = reason
        self._until = now + self._recheck_s

    def release(
        self,
        kafka,
        offsets: dict[tuple[str, int], tuple[int, int]],
        now: float,
        *,
        recovery_positions: dict[tuple[str, int], int] | None = None,
    ) -> None:
        """The held flush was accepted (its offsets are committed): resume.

        `offsets` is the high-water range per partition over every delivery
        buffered in this process (the released flush plus any deferred
        batches and held deliveries), read BEFORE the loop clears or drains
        them. Only the released flush's offsets are committed; seeking past
        all buffered deliveries prevents Kafka from redelivering rows this
        process still holds in memory. In recovery mode,
        `recovery_positions` carries the broker-validated next-fetch
        position, which may be past tombstones not represented in
        `offsets`."""
        if self._until is None:
            return
        if self._paused:
            kafka.resume(self._paused)
            for tp in self._paused:
                key = (tp.topic, tp.partition)
                if recovery_positions is not None and key in recovery_positions:
                    target = recovery_positions[key]
                elif key in offsets:
                    target = offsets[key][1] + 1
                elif key in self._positions:
                    target = self._positions[key]
                else:
                    continue  # never fetched: it starts from the committed offset as it would have
                kafka.seek(TopicPartition(tp.topic, tp.partition, target))
        log.info(
            "Held flush accepted after %.0fs (reason=%s); consumption resumed on %d partition(s)",
            now - (self._since or now),
            self._reason,
            len(self._paused),
        )
        if self._reason is not None:
            metrics.flush_held.labels(reason=self._reason).set(0)
        self._until = self._since = self._reason = None
        self._paused, self._positions = [], {}


def _held_lag_positions(offsets: dict[tuple[str, int], tuple[int, int]]) -> list:
    """Lag positions while a flush is held: the FIRST offset of every
    partition in the pending batch, i.e. what is committed. The flushed
    positions the loop normally reports (`last + 1`) would claim rows the
    hold has not written, and a held pipeline whose lag looks normal is
    the failure a hold exists to make visible."""
    return [TopicPartition(topic, partition, first) for (topic, partition), (first, _last) in offsets.items()]


def _staged_hold_lag_positions(
    offsets: dict[tuple[str, int], tuple[int, int]],
    deliveries: list[tuple[str, int, int]],
) -> list[TopicPartition]:
    """Lag positions while raw staged messages are held in conversion.

    Report the earliest uncommitted offset for every affected partition,
    including partitions that only exist in the held raw deliveries.
    """
    earliest = {key: first for key, (first, _last) in offsets.items()}
    for topic, partition, offset in deliveries:
        key = (topic, partition)
        if key not in earliest or offset < earliest[key]:
            earliest[key] = offset
    return [TopicPartition(topic, partition, offset) for (topic, partition), offset in sorted(earliest.items())]


def _flush_deadline(sink) -> tuple[float, float] | None:
    """(wall-clock budget for one flush, seconds to reserve per attempt),
    or None when this sink does not bound its flushes by the clock.

    A duck-typed hook like `is_retryable` and `write_retry_budget`, so
    DuckLake — whose outer three attempts cannot approach the liveness
    deadline, and which carries its own inner bound — is unaffected by
    not implementing it.
    """
    deadline = getattr(sink, "write_flush_deadline", None)
    if deadline is None:
        return None
    return deadline()


def _write_with_retry(
    sink,
    consolidated,
    *,
    destination: str = "ducklake",
    write_kwargs=None,
    now=time.monotonic,
    on_attempt_failure=None,
    on_attempt_start=None,
):
    """Write to the sink with exponential backoff on transient failures.

    Returns the record count the sink actually wrote (0 when it skipped the
    batch whole, e.g. every column was a VARIANT companion collision).

    `on_attempt_failure`, when supplied, observes each failed sink.write
    attempt before retry classification; recovery uses it to remember an
    earlier uncertain submission across retries so a later refusal cannot
    abort it. `on_attempt_start` runs immediately before each send, so a
    replacement ledger attempt is created only when a retry actually runs.

    `write_kwargs` is the per-call escape hatch for backends that need to
    know WHICH batch this is, not just what is in it (the icebox sink
    took its Kafka offsets this way at tag `final-iceberg`).
    DuckLakeSink.write takes the batch alone, so the default is empty.
    The same kwargs go to every attempt — a retry must be recognizable as
    the same flush, not merely a similar one.

    A sink may also declare a failure non-retryable via `is_retryable()`
    (a permanent 422 is not worth three attempts and a backoff; crash the
    pod now and let the operator see it), and may publish its own retry
    budget and Retry-After hint.

    THE ATTEMPT COUNT IS NOT THE ONLY BOUND. A sink that publishes
    `write_flush_deadline()` also gets a wall-clock one, checked before
    every backoff sleep: if the elapsed time plus that sleep plus what
    the next attempt is expected to cost would pass the budget, the loop
    stops and re-raises the last error instead of starting an attempt it
    cannot finish. The outcome is the one exhausting the attempts already
    produces — crash, restart, replay from Kafka, offsets never
    advanced — with the difference that it happens while the process can
    still log WHY. Without it the next attempt runs, the consume loop
    (single threaded) records no poll, and `server.HealthState` SIGKILLs
    the pod mid-flush: the one failure that leaves nothing in its own
    logs. See `config.hoglake_flush_deadline` for the three costs the
    startup model cannot see.

    `now` is the clock, injectable so the deadline is testable without
    spending eight minutes of it.
    """
    write_kwargs = write_kwargs or {}
    max_attempts, base_delay = _write_retry_budget(sink)
    classify_retryable = getattr(sink, "is_retryable", None)
    started = now()
    for attempt in range(max_attempts):
        if on_attempt_start is not None:
            on_attempt_start()
        try:
            return sink.write(consolidated, **write_kwargs)
        except Exception as exc:
            if on_attempt_failure is not None:
                on_attempt_failure(exc)
            error_type = _classify_write_error(exc, destination)
            metrics.errors_total.labels(type=error_type).inc()
            if isinstance(exc, sink_mod.FlushHeld):
                # Neither retried nor permanent: the main loop holds the
                # batch and tries again later (`_FlushHold`). Checked
                # before the classifier, which would call it permanent
                # and tag it for the shutdown path to skip.
                raise
            permanent = classify_retryable is not None and not classify_retryable(exc)
            if permanent:
                log.error(
                    "Write failed permanently (attempt %d/%d, type=%s); not retrying",
                    attempt + 1,
                    max_attempts,
                    error_type,
                    exc_info=True,
                )
                _mark_permanent_write_failure(exc)
                raise
            if attempt == max_attempts - 1:
                raise
            delay = _retry_delay(sink, attempt, base_delay)
            # Read AFTER the failed attempt, every time: the hoglake
            # sink's reservation is derived from the duration of the
            # prepare it just ran, so the first attempt of a 2 GiB
            # variant flush is what tells the loop what the second will
            # cost. Read once up front it would price every attempt at
            # the pre-flush floor.
            deadline = _flush_deadline(sink)
            if deadline is not None:
                budget_s, attempt_cost_s = deadline
                elapsed = now() - started
                if elapsed + delay + attempt_cost_s > budget_s:
                    # Measured BEFORE the sleep, and including it: the
                    # question is whether the attempt this sleep leads to
                    # can finish inside the budget, not whether we are
                    # already past it. Logged as a distinct, greppable
                    # fact rather than folded into the generic retry
                    # warning, because "the pod gave up early on purpose"
                    # and "the pod ran out of attempts" look identical in
                    # the exception and lead to different investigations.
                    log.error(
                        "Write failed and the flush deadline leaves no room for another attempt "
                        "(flush_deadline_exceeded=true attempts=%d/%d elapsed=%.1fs next_delay=%.1fs "
                        "attempt_reserve=%.1fs budget=%.1fs type=%s); raising rather than being killed "
                        "mid-flush by the liveness probe",
                        attempt + 1,
                        max_attempts,
                        elapsed,
                        delay,
                        attempt_cost_s,
                        budget_s,
                        error_type,
                        exc_info=True,
                    )
                    metrics.errors_total.labels(type="flush_deadline_exceeded").inc()
                    raise
            log.warning(
                "Write failed (attempt %d/%d, type=%s), retrying in %.1fs",
                attempt + 1,
                max_attempts,
                error_type,
                delay,
                exc_info=True,
            )
            # Invalidate caches so retry re-checks table existence and schema —
            # another pod may have created the table or changed columns.
            sink.reset_caches()
            time.sleep(delay)


def _sink_write_kwargs(
    cfg,
    offsets: dict[tuple[str, int], tuple[int, int]],
    trigger: str = "unknown",
    *,
    commit_key: str | None = None,
) -> dict:
    """Per-call arguments for backends that need to know WHICH batch this
    is, not only what is in it.

    `offsets` is the consume loop's (topic, partition) -> (first, last)
    offset map for everything in the pending buffer: the exact Kafka
    range this flush is about to publish and then commit. Flattened to a
    sorted tuple of `(topic, partition, first, last)` so it is hashable
    and order-independent, and so it is identical on every retry of the
    same flush — HoglakeSink hashes it into the commit's idempotency key,
    which is what turns a retry after a lost commit response into a
    replay instead of a second publication.

    BOTH ends of the range, not just the high end. A key naming only the
    high offset says "everything up to here", which is not the row set a
    flush publishes: rewind a partition and re-consume, and a flush of
    [0, 41] carries the name of an earlier flush of [30, 41], whose
    receipt then reports it as already published — offsets advance over
    rows that were never written.

    `trigger` is why this flush is happening now — the same value
    `batches_flushed_total` is labelled with. HoglakeSink writes it into
    the snapshot's commit message, where it separates a flush that filled
    its buffer from one that ran out of time and from the last flush
    before a shutdown. It is NOT part of the flush identity: the same
    rows flushed for a different reason are the same rows, and a restart
    that reaches the size trigger where the previous process reached the
    time trigger must still be recognized as a replay.

    DuckLake takes no per-call identity: its INSERT sits in a transaction
    whose commit outcome the client always learns, so a retry there
    cannot be ambiguous the way a lost HTTP response is. It records no
    snapshot message either, so the trigger has nowhere to go. The seam
    stays empty for it — the same shape the icebox sink used at tag
    `final-iceberg`.
    """
    if cfg.destination != "hoglake":
        return {}
    flushed = tuple(sorted((topic, partition, first, last) for (topic, partition), (first, last) in offsets.items()))
    kwargs = {"kafka_offsets": flushed, "trigger": trigger}
    if commit_key is not None:
        kwargs["commit_key"] = commit_key
    return kwargs


def _commit_partition_errors(result) -> list[str]:
    """Describe per-partition errors returned by a synchronous Kafka commit."""
    if result is None:
        return []
    try:
        items = list(result)
    except TypeError:
        return []
    failures = []
    for tp in items:
        error = getattr(tp, "error", None)
        if error is None:
            continue
        failures.append(
            f"{getattr(tp, 'topic', '?')}[{getattr(tp, 'partition', '?')}]@{getattr(tp, 'offset', '?')}: {error}"
        )
    return failures


def _is_partition_eof(error) -> bool:
    """Whether a Kafka message error is a normal end-of-partition notification."""
    code = getattr(error, "code", None)
    if callable(code):
        try:
            return code() == KafkaError._PARTITION_EOF
        except Exception:  # noqa: BLE001 - malformed error objects are real errors
            return False
    return error == KafkaError._PARTITION_EOF


def _commit_kafka_offsets(kafka, tp_offsets: list[TopicPartition], *, verify=None) -> None:
    if not tp_offsets:
        return
    for attempt in range(_COMMIT_MAX_RETRIES):
        try:
            if verify is not None:
                verify(tp_offsets)
            result = kafka.commit(offsets=tp_offsets, asynchronous=False)
            failures = _commit_partition_errors(result)
            if failures:
                raise KafkaException("Kafka offset commit failed: " + "; ".join(failures))
            return
        except recovery_mod.UnsupportedRecoveryTransformError:
            metrics.errors_total.labels(type="offset_commit").inc()
            raise
        except Exception:
            metrics.errors_total.labels(type="offset_commit").inc()
            if attempt == _COMMIT_MAX_RETRIES - 1:
                log.error(
                    "Offset commit failed after %d attempts — duplicates possible on restart",
                    _COMMIT_MAX_RETRIES,
                    exc_info=True,
                )
                raise
            delay = _COMMIT_BASE_DELAY_S * (2**attempt)
            log.warning(
                "Offset commit failed (attempt %d/%d), retrying in %.1fs",
                attempt + 1,
                _COMMIT_MAX_RETRIES,
                delay,
                exc_info=True,
            )
            time.sleep(delay)


def _commit_sparse_progress(recovery, kafka, sparse_progress, offsets, *, verify=None) -> list[TopicPartition]:
    """Advance and commit checkpoints for partitions with sparse-only progress."""
    if recovery is None or recovery.token is None or not sparse_progress:
        return []
    sparse_offsets = []
    eligible = [pair for pair in sorted(sparse_progress) if pair not in offsets]
    if not eligible:
        return []
    recovery.advance_checkpoints(eligible)
    for topic, partition in eligible:
        checkpoint = recovery.checkpoint(topic, partition)
        if checkpoint is not None:
            sparse_offsets.append(TopicPartition(topic, partition, checkpoint.committed_offset))
        sparse_progress.discard((topic, partition))
    if sparse_offsets:
        _commit_kafka_offsets(kafka, sparse_offsets, verify=verify)
        for tp in sparse_offsets:
            metrics.last_committed_offset.labels(partition=str(tp.partition)).set(tp.offset)
    return sparse_offsets


def _flush(
    sink,
    cfg,
    kafka,
    consolidated,
    pending_bytes,
    pending_records,
    offsets,
    elapsed,
    trigger="time",
    *,
    recovery=None,
    pending_deliveries=None,
    commit_verify=None,
):
    """Write to the sink, commit offsets, update metrics."""
    staged_outcome = isinstance(consolidated, staged.StagedConversion)
    if staged_outcome:
        counts = consolidated.rejection_counts()
        if counts:
            summary = ", ".join(f"{reason}={count}" for reason, count in sorted(counts.items()))
            metrics.errors_total.labels(type="staging_conversion").inc()
            raise staged.StagingConversionHeld(
                f"holding flush of {len(consolidated.rejections)} message(s): "
                f"{sum(counts.values())} rejected ({summary})"
            )
        if consolidated.table is None:
            metrics.errors_total.labels(type="staging_conversion").inc()
            raise staged.StagingConversionHeld("holding flush of 0 converted row(s): staged buffer has no rows")
        consolidated = consolidated.table
    if staged_outcome or staged.is_staged_table(consolidated):
        summary = staged.staged_table_rejection_summary(consolidated)
        if summary is not None:
            metrics.errors_total.labels(type="staging_conversion").inc()
            raise staged.StagingConversionHeld(
                f"holding flush of {len(consolidated)} converted row(s): "
                f"staged conversion rejected messages ({summary})"
            )
        if not isinstance(sink, staged.StagedSink):
            metrics.errors_total.labels(type="staging_evidence").inc()
            raise staged.StagingEvidenceHeld("staged conversion requires a receipt-aware sink")
    attempt = None
    commit_key = None
    planned_copies = ()
    staged_recovery = False
    staged_input_copy_ids: tuple[str, ...] = ()
    staged_plan: tuple[recovery_mod.StagedPlanCopy, ...] = ()
    expected_published_copy_ids: tuple[str, ...] = ()
    expected_published_copies: tuple[recovery_mod.PublishedCopy | recovery_mod.StagedPlanCopy, ...] = ()
    already_handled_copies: tuple[tuple[recovery_mod.PublishedCopy, recovery_mod.PublishedCopy], ...] = ()
    expected_published_count = pending_records
    deliveries_to_record = None
    ranges = ()
    if recovery is not None:
        if pending_deliveries is None:
            raise ValueError("recovery mode requires the exact delivered offsets for this flush")
        if getattr(cfg, "filter_keep_field", None) is not None or getattr(cfg, "filter_drop_field", None) is not None:
            raise recovery_mod.UnsupportedRecoveryTransformError(
                "recovery does not support record filters: filtered copies cannot be proven per offset"
            )
        if pending_records != len(pending_deliveries):
            raise recovery_mod.UnsupportedRecoveryTransformError(
                f"flush has {pending_records} rows for {len(pending_deliveries)} delivered records; "
                "refusing to credit unproven copies"
            )
        recovery.ensure_bound(sink, consolidated.schema)
        staged_recovery = isinstance(sink, staged.StagedSink) or any(
            isinstance(item, (tuple, list)) and len(item) == 4 for item in pending_deliveries
        )
        if staged_recovery:
            if not isinstance(sink, staged.StagedSink):
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged copy identities require a receipt-aware sink"
                )
            if not pending_deliveries:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged recovery requires explicit delivered copy identities"
                )
            for item in pending_deliveries:
                if not isinstance(item, (tuple, list)) or len(item) != 4:
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        "staged recovery requires explicit (topic, partition, offset, copy_id) deliveries; "
                        "refusing deterministic copy IDs"
                    )
                topic, partition, offset, copy_id = item
                if not isinstance(topic, str) or topic != recovery.scope.stream:
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        f"staged delivery topic {topic!r} does not match recovery stream {recovery.scope.stream!r}"
                    )
                if type(partition) is not int or partition < 0 or type(offset) is not int or offset < 0:
                    raise recovery_mod.UnsupportedRecoveryTransformError(f"invalid staged delivery position {item!r}")
                if not staged.valid_receipt_id(copy_id):
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        f"invalid staged copy_id {copy_id!r} for delivery {topic}:{partition}:{offset}"
                    )
                range_for_partition = offsets.get((topic, partition))
                if range_for_partition is None or not (range_for_partition[0] <= offset <= range_for_partition[1]):
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        f"staged delivery {topic}:{partition}:{offset} is outside the flush offsets"
                    )
            positions = [(topic, partition, offset) for topic, partition, offset, _ in pending_deliveries]
            if len(positions) != len(set(positions)):
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged recovery received duplicate delivery offsets"
                )
            try:
                staged_input_copy_ids = staged.StagedSink.row_copy_ids(consolidated)
            except (TypeError, ValueError) as exc:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    f"staged batch does not carry valid copy identities: {exc}"
                ) from exc
            delivered_copy_ids = tuple(item[3] for item in pending_deliveries)
            if staged_input_copy_ids != delivered_copy_ids:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged row copy IDs do not match the delivered copy IDs in order; "
                    "refusing to bind copies or advance the checkpoint"
                )
            try:
                staged_row_identities = staged.row_identities(
                    consolidated,
                    target_generation=recovery.scope.generation,
                )
            except (TypeError, ValueError) as exc:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    f"staged batch does not carry full staged identities: {exc}"
                ) from exc
            if len(staged_row_identities) != len(pending_deliveries):
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged row identities do not match the delivered records"
                )
            staged_plan_entries: list[recovery_mod.StagedPlanCopy] = []
            for (topic, partition, offset, copy_id), (team_id, source_id, row_copy_id) in zip(
                pending_deliveries, staged_row_identities, strict=True
            ):
                if row_copy_id != copy_id:
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        f"staged row identity {row_copy_id!r} does not match delivered copy_id {copy_id!r} "
                        f"at {topic}:{partition}:{offset}"
                    )
                try:
                    staged_plan_entries.append(
                        recovery_mod.StagedPlanCopy(topic, partition, offset, team_id, source_id, copy_id)
                    )
                except (TypeError, ValueError) as exc:
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        f"invalid staged recovery plan entry for {topic}:{partition}:{offset}: {exc}"
                    ) from exc
            staged_plan = tuple(staged_plan_entries)
            deliveries_to_record = [
                (topic, partition, offset, (copy_id,)) for topic, partition, offset, copy_id in pending_deliveries
            ]
            planned_copies = tuple(entry.projection for entry in staged_plan)
        else:
            for item in pending_deliveries:
                if not isinstance(item, (tuple, list)) or len(item) != 3:
                    raise recovery_mod.UnsupportedRecoveryTransformError(f"invalid recovery delivery record {item!r}")
            deliveries_to_record = pending_deliveries
            # The exact payload copy set bound into the commit key before
            # submission. Reconciliation credits only this frozen set.
            planned_copies = tuple(
                recovery_mod.PublishedCopy(
                    topic,
                    partition,
                    offset,
                    recovery_mod.deterministic_copy_id(topic, partition, offset),
                )
                for topic, partition, offset in pending_deliveries
            )

    sort_indices = _sort_indices(consolidated, cfg)
    if sort_indices is not None:
        consolidated = consolidated.take(sort_indices)
    if staged_recovery:
        # The delivery mapping is fixed before sorting: row i belongs to
        # pending_deliveries[i]. Sorting may permute rows for layout only
        # through the exact permutation returned by _sort_indices; it must
        # preserve every bound full staged identity.
        if sort_indices is None:
            sorted_staged_plan = staged_plan
        else:
            permutation = sort_indices.to_pylist()
            sorted_staged_plan = tuple(staged_plan[index] for index in permutation)
            expected_sorted_copy_ids = tuple(entry.copy_id for entry in sorted_staged_plan)
            try:
                sorted_copy_ids = staged.StagedSink.row_copy_ids(consolidated)
            except (TypeError, ValueError) as exc:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    f"sorted staged batch does not carry valid copy identities: {exc}"
                ) from exc
            if sorted_copy_ids != expected_sorted_copy_ids:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "sorted staged row copy IDs do not match the sort permutation of the delivered copies"
                )
        # Staged receipt joins collapse identical duplicate rows sharing one
        # receipt key. Account for the dropped delivery offsets as verified
        # already-handled copies of the published row before the sink runs,
        # so publication never returns fewer rows than the recovery plan
        # expects and the checkpoint can advance across every offset.
        try:
            duplicate_drops = staged.identical_duplicate_drops(
                consolidated,
                target_generation=recovery.scope.generation,
            )
        except (TypeError, ValueError) as exc:
            raise recovery_mod.UnsupportedRecoveryTransformError(
                f"staged batch duplicate identities could not be verified: {exc}"
            ) from exc
        handled: list[tuple[recovery_mod.PublishedCopy, recovery_mod.PublishedCopy]] = []
        for dropped_index, kept_index in sorted(duplicate_drops.items()):
            duplicate = sorted_staged_plan[dropped_index]
            committed = sorted_staged_plan[kept_index]
            if (
                duplicate.team_id != committed.team_id
                or duplicate.source_id != committed.source_id
                or duplicate.copy_id != committed.copy_id
            ):
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "collapsed staged duplicate does not reference a published copy with the same staged identity"
                )
            handled.append((duplicate.projection, committed.projection))
        already_handled_copies = tuple(handled)
        handled_indices = set(duplicate_drops)
        expected_published_copies = tuple(
            sorted_staged_plan[index] for index in range(len(sorted_staged_plan)) if index not in handled_indices
        )
        expected_published_copy_ids = tuple(copy.copy_id for copy in expected_published_copies)
        expected_published_count = len(expected_published_copies)

    if recovery is not None:
        exactness = getattr(sink, "row_exactness_problem", None)
        if exactness is None:
            raise recovery_mod.UnsupportedRecoveryTransformError(
                "sink cannot prove row-preserving writes for the recovery ledger"
            )
        problem = exactness(consolidated)
        if problem is not None:
            raise recovery_mod.UnsupportedRecoveryTransformError(problem)
        ranges = tuple((topic, partition, first, last) for (topic, partition), (first, last) in sorted(offsets.items()))
        commit_key_fn = getattr(sink, "commit_key", None)
        if staged_recovery:
            if not callable(commit_key_fn):
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged recovery sink cannot derive a full staged commit key"
                )
            commit_key = commit_key_fn(recovery.scope, ranges, planned_copies=staged_plan)
            if commit_key is None:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged recovery plan is missing or ambiguous; refusing to derive a fallback commit key"
                )
        else:
            if commit_key_fn is not None:
                commit_key = commit_key_fn(recovery.scope, ranges, planned_copies=planned_copies)
            if commit_key is None:
                commit_key = recovery_mod.derive_commit_key(recovery.scope, ranges, planned_copies=planned_copies)
        if staged_recovery and not callable(getattr(sink, "commit_key_matches", None)):
            raise recovery_mod.UnsupportedRecoveryTransformError(
                "staged recovery sink cannot verify staged commit keys; refusing to accept an ordinary or legacy key"
            )
        key_plan = staged_plan if staged_recovery else planned_copies
        if not recovery_mod.commit_key_matches_sink(sink, recovery.scope, ranges, key_plan, commit_key):
            raise recovery_mod.UnsupportedRecoveryTransformError(
                "recovery commit key does not bind the planned ordered copy identities and offset ranges"
            )
        if deliveries_to_record:
            checkpoints: dict[tuple[str, int], tuple[int, int] | None] = {}
            filtered_deliveries = []
            for item in deliveries_to_record:
                topic, partition, offset = str(item[0]), int(item[1]), int(item[2])
                key = (topic, partition)
                if key not in checkpoints:
                    checkpoint = recovery.checkpoint(topic, partition)
                    if (
                        checkpoint is not None
                        and checkpoint.start_offset is not None
                        and checkpoint.committed_offset > checkpoint.start_offset
                    ):
                        checkpoints[key] = (checkpoint.start_offset, checkpoint.committed_offset)
                    else:
                        checkpoints[key] = None
                bounds = checkpoints[key]
                if bounds is not None and bounds[0] <= offset < bounds[1]:
                    continue
                filtered_deliveries.append(item)
            deliveries_to_record = filtered_deliveries
        recovery.record_deliveries(deliveries_to_record)
        attempt = recovery.begin_flush(
            ranges,
            commit_key=commit_key,
            planned_copies=planned_copies,
            staged_plan=staged_plan,
            already_handled_copies=already_handled_copies,
            exact=True,
        )
        commit_key = attempt.commit_key or commit_key
        if not recovery_mod.commit_key_matches_sink(sink, recovery.scope, ranges, key_plan, commit_key):
            raise recovery_mod.UnsupportedRecoveryTransformError(
                "recovery attempt commit key does not bind the planned ordered copy identities and offset ranges"
            )

    if recovery is not None and commit_verify is not None:
        commit_verify([TopicPartition(topic, partition, 0) for topic, partition in sorted(offsets)])
    t0 = time.monotonic()
    write_kwargs = _sink_write_kwargs(cfg, offsets, trigger, commit_key=commit_key)
    if recovery is not None:
        write_kwargs["expected_table_uuid"] = recovery.scope.generation
        write_kwargs["require_all_rows"] = True
        if staged_recovery:
            write_kwargs["commit_plan"] = staged_plan
            write_kwargs["stream_identity"] = recovery.scope.stream_identity

        def bind_attempt_submission(_attempt):
            def mark_submitted():
                nonlocal attempt
                updated = recovery.mark_submitted(_attempt)
                if updated is not None:
                    attempt = updated

            write_kwargs["on_commit_submit"] = mark_submitted

        if attempt is not None:
            bind_attempt_submission(attempt)
    uncertain_submission = bool(attempt is not None and attempt.state == recovery_mod.STATE_UNCERTAIN)
    definitive_refusal_seen = False

    def start_write_attempt():
        nonlocal attempt
        if recovery is None or attempt is not None:
            return
        attempt = recovery.begin_flush(
            ranges,
            commit_key=commit_key,
            planned_copies=planned_copies,
            staged_plan=staged_plan,
            already_handled_copies=already_handled_copies,
            exact=True,
        )
        bind_attempt_submission(attempt)

    def note_write_failure(_exc):
        nonlocal attempt, uncertain_submission, definitive_refusal_seen
        if isinstance(_exc, sink_mod.FlushHeld):
            # A held flush is defined to be refused before publication;
            # a wrapper may still expose the wrapped sink's previous
            # submitted flag, which must not turn a hold into an
            # uncertain submission.
            return
        pre_submit = getattr(sink, "last_write_was_pre_submit", lambda: True)()
        definitive = getattr(sink, "last_write_was_definitive_refusal", lambda: False)()
        confirmed_pre_send = bool(getattr(sink, "last_write_failure_confirmed_pre_send", lambda: False)())
        maybe_submitted = getattr(sink, "prepared_may_have_been_submitted", None)
        if (
            attempt is not None
            and not uncertain_submission
            and confirmed_pre_send
            and callable(maybe_submitted)
            and maybe_submitted() is False
        ):
            try:
                recovery.abort_flush(attempt, verified_not_committed=True)
                attempt = None
            except Exception:
                log.warning(
                    "Could not resolve confirmed pre-send recovery attempt %s before retrying",
                    attempt.flush_id,
                    exc_info=True,
                )
                uncertain_submission = True
            return
        if uncertain_submission:
            if not definitive:
                return
            # An earlier send was ambiguous and this refusal discarded the
            # cached request. Rebuilding would publish the range a second
            # time if the earlier send landed, so resolve it by receipt.
            outcome = recovery.reconcile_attempt(attempt)
            if outcome == "committed":
                if not recovery_mod.commit_key_matches_sink(
                    sink,
                    recovery.scope,
                    ranges,
                    key_plan,
                    attempt.commit_key or commit_key,
                ):
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        f"pending flush {attempt.flush_id} has a commit key that is not bound to its "
                        "recovery publication plan; refusing to credit a reused receipt"
                    )
                raise _AmbiguousCommitReconciled()
            if outcome == "not_committed":
                recovery.abort_flush(attempt, verified_not_committed=True)
                attempt = None
                uncertain_submission = False
                return
            log.warning(
                "Ambiguous flush %s lost its prepared request and has no commit receipt; "
                "refusing to rebuild or resend until reconciliation proves the outcome",
                attempt.flush_id,
            )
            # This raise exits before the retry loop can tag the failure
            # permanent. Keep shutdown's final flush from reopening the
            # uncertain attempt and rebuilding a fresh request.
            _mark_permanent_write_failure(_exc)
            raise _exc
        if definitive:
            # The server answered and refused this commit, so no receipt
            # can exist. Persist the refusal now; a replacement attempt is
            # opened only if the retry loop actually starts another send.
            try:
                recovery.abort_flush(attempt, verified_not_committed=True)
                attempt = None
            except Exception:
                log.warning(
                    "Could not resolve refused recovery attempt %s before retrying",
                    attempt.flush_id,
                    exc_info=True,
                )
                definitive_refusal_seen = True
            return
        if not pre_submit:
            uncertain_submission = True

    reconciled_commit = False
    try:
        records_written = _write_with_retry(
            sink,
            consolidated,
            destination=cfg.destination,
            write_kwargs=write_kwargs,
            on_attempt_failure=note_write_failure if recovery is not None else None,
            on_attempt_start=start_write_attempt if recovery is not None else None,
        )
    except _AmbiguousCommitReconciled:
        records_written = 0
        reconciled_commit = True
    except Exception as exc:
        if recovery is not None and attempt is not None:
            pre_submit = getattr(sink, "last_write_was_pre_submit", lambda: True)()
            definitive = getattr(sink, "last_write_was_definitive_refusal", lambda: False)()
            if not uncertain_submission and (
                pre_submit
                or definitive
                or definitive_refusal_seen
                or isinstance(
                    exc,
                    (
                        sink_mod.FlushHeld,
                        recovery_mod.DestinationChangedError,
                        recovery_mod.UnsupportedRecoveryTransformError,
                    ),
                )
            ):
                try:
                    recovery.abort_flush(
                        attempt,
                        verified_not_committed=bool(definitive or definitive_refusal_seen),
                    )
                except Exception:
                    log.warning(
                        "Could not abort recovery attempt %s after a pre-submit failure",
                        attempt.flush_id,
                        exc_info=True,
                    )
        raise
    write_duration = time.monotonic() - t0

    if recovery is not None:
        replayed = getattr(sink, "last_write_was_replay", lambda: False)()
        if staged_recovery:
            actual_copy_ids = getattr(sink, "last_write_copy_ids", ())
            if callable(actual_copy_ids):
                actual_copy_ids = actual_copy_ids()
            actual_copy_ids = tuple(actual_copy_ids or ())
            if actual_copy_ids:
                if actual_copy_ids != expected_published_copy_ids:
                    recovery.mark_unproven(attempt)
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        "published staged copy IDs do not match the planned copy IDs in order; "
                        "refusing to advance the checkpoint"
                    )
            elif not replayed and not reconciled_commit:
                recovery.mark_unproven(attempt)
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    "staged sink did not report published copy IDs; refusing to credit unproven copies"
                )
            else:
                # A replay has no fresh receipt join to report copy IDs.
                # The durable commit key binds the scope, ranges, and the
                # ordered (offset, copy_id) publication plan; the sink only
                # reports replay after confirming the prepared payload or
                # receipt under that exact key. Require the durable key to
                # match the recorded plan before checkpointing instead of
                # re-reading the input table as evidence.
                if not recovery_mod.commit_key_matches_sink(
                    sink,
                    recovery.scope,
                    ranges,
                    key_plan,
                    attempt.commit_key or commit_key,
                ):
                    recovery.mark_unproven(attempt)
                    raise recovery_mod.UnsupportedRecoveryTransformError(
                        "replayed staged commit key does not bind the planned copy identities; "
                        "refusing to advance the checkpoint"
                    )
        if replayed or reconciled_commit or records_written == expected_published_count:
            published = expected_published_copies if staged_recovery else planned_copies
        else:
            recovery.mark_unproven(attempt)
            raise recovery_mod.UnsupportedRecoveryTransformError(
                f"sink published {records_written} of {expected_published_count} rows; "
                "refusing to credit unproven copies"
            )
        if (replayed or reconciled_commit) and attempt is not None:
            # A replay or receipt reconciliation confirms a prior publication
            # under the durable commit key without issuing a new catalog call,
            # so the sink callback may not have run. Record the submission
            # barrier before crediting it.
            attempt = recovery.mark_submitted(attempt)
        try:
            recovery.commit_flush(attempt, published_copies=published)
        except Exception as exc:
            # The sink may already have cleared its prepared request after a
            # successful append. Keep shutdown from reopening this attempt and
            # sending a fresh append without a receipt check.
            _mark_permanent_write_failure(exc)
            raise
        recovery.advance_checkpoints(sorted(offsets))
        tp_offsets = []
        for topic, partition in sorted(offsets):
            checkpoint = recovery.checkpoint(topic, partition)
            last = offsets[(topic, partition)][1]
            if checkpoint is None or checkpoint.committed_offset < last + 1:
                raise recovery_mod.UnsupportedRecoveryTransformError(
                    f"checkpoint for {topic} [{partition}] stopped at "
                    f"{None if checkpoint is None else checkpoint.committed_offset} before {last + 1}; "
                    "refusing to advance past unproven offsets"
                )
            tp_offsets.append(TopicPartition(topic, partition, checkpoint.committed_offset))
    else:
        # Commit offsets synchronously — at-least-once requires knowing commit succeeded
        tp_offsets = [
            TopicPartition(topic, partition, last + 1)  # +1: committed offset is next-to-fetch
            for (topic, partition), (_first, last) in offsets.items()
        ]
    _commit_kafka_offsets(kafka, tp_offsets, verify=commit_verify)

    log.info(
        "Flush: %d records, %d bytes, %d columns, write=%.2fs, elapsed=%.1fs",
        len(consolidated),
        pending_bytes,
        len(consolidated.schema),
        write_duration,
        elapsed,
    )

    metrics.flush_duration_seconds.observe(write_duration)
    metrics.flush_size_bytes.observe(pending_bytes)
    metrics.flush_size_records.observe(pending_records)
    # The sink's count, not pending_records: a skipped batch (all columns
    # were companion collisions) is records_skipped, not records_written.
    metrics.records_written_total.inc(records_written)
    metrics.batches_flushed_total.labels(trigger=trigger).inc()
    server.health.record_flush()

    for tp in tp_offsets:
        metrics.last_committed_offset.labels(partition=str(tp.partition)).set(tp.offset)


def _update_lag_metrics(kafka, admin, tp_offsets, auto_offset_reset):
    """Refresh millpond_consumer_lag for every assigned partition.

    Called periodically, not on every flush. Partitions that delivered
    since the last flush use their flushed positions. Idle partitions fall
    back to the librdkafka fetch position, then the committed offset, then
    the auto.offset.reset target. Without the idle refresh, a partition
    with zero deliveries keeps a frozen gauge for the whole pod lifetime
    (PostHog/millpond#133). Watermarks come from one batched AdminClient
    query instead of a per-partition consumer RPC.
    """
    positions = {tp.partition: tp.offset for tp in tp_offsets}
    try:
        assigned = kafka.assignment()
    except Exception:
        assigned = []
    idle = [tp for tp in assigned if tp.partition not in positions]
    if idle:
        try:
            for ptp in kafka.position(idle):
                if ptp.offset >= 0:
                    positions[ptp.partition] = ptp.offset
        except Exception:
            pass  # fall through to committed, then the reset target
        unresolved = [tp for tp in idle if tp.partition not in positions]
        if unresolved:
            try:
                for ctp in kafka.committed(unresolved, timeout=5):
                    if ctp.error is None and ctp.offset >= 0:
                        positions[ctp.partition] = ctp.offset
            except Exception:
                pass  # the reset-target fallback below still applies
    query = list(tp_offsets) + idle
    if not query:
        return
    watermarks = consumer.query_watermarks(admin, query)
    for partition, (low, high) in watermarks.items():
        position = positions.get(partition)
        if position is None:
            # Fresh and never-fetched: librdkafka will start at the reset
            # target on first fetch, so report lag from that position.
            position = high if auto_offset_reset == "latest" else low
        metrics.consumer_lag.labels(partition=str(partition)).set(max(0, high - position))


def _recovery_message_position(
    recovery,
    msg,
    expected_offsets: dict[tuple[str, int], int],
    *,
    sparse_spans: list[tuple[str, int, int, int]] | None = None,
) -> bool:
    """Validate a delivered record's offset and record source-confirmed gaps."""
    topic = msg.topic()
    partition = msg.partition()
    offset = msg.offset()
    if offset < 0:
        raise recovery_mod.UnsupportedRecoveryTransformError(
            f"Kafka delivered invalid offset {offset} for {topic} [{partition}] in recovery mode"
        )
    key = (topic, partition)
    expected = expected_offsets.get(key)
    if expected is None:
        raise recovery_mod.UnsupportedRecoveryTransformError(
            f"Kafka delivered {topic} [{partition}] at {offset} without a validated start position"
        )
    if offset < expected:
        raise recovery_mod.UnsupportedRecoveryTransformError(
            f"Kafka delivered {topic} [{partition}] at {offset} behind validated position {expected}; "
            "refusing to rewind or replay in recovery mode"
        )
    sparse = False
    if offset > expected:
        # The broker's fetch position was validated and it returned the
        # next visible record at `offset`; the intervening positions have
        # no deliverable record (transaction marker or compaction gap).
        if sparse_spans is not None:
            sparse_spans.append((topic, partition, expected, offset - 1))
        else:
            recovery.record_sparse_range(
                topic,
                partition,
                first_offset=expected,
                last_offset=offset - 1,
                source_confirmed=True,
            )
        sparse = True
    expected_offsets[key] = offset + 1
    return sparse


def _recovery_partition_eof(
    recovery,
    msg,
    expected_offsets: dict[tuple[str, int], int],
    *,
    sparse_spans: list[tuple[str, int, int, int]] | None = None,
) -> bool:
    """Validate a partition EOF event and confirm any sparse tail before it."""
    topic = msg.topic()
    partition = msg.partition()
    offset = msg.offset()
    if offset is None or offset < 0:
        raise recovery_mod.UnsupportedRecoveryTransformError(
            f"Kafka reported invalid partition EOF offset {offset} for {topic} [{partition}] in recovery mode"
        )
    key = (topic, partition)
    expected = expected_offsets.get(key)
    if expected is None:
        raise recovery_mod.UnsupportedRecoveryTransformError(
            f"Kafka reported partition EOF for {topic} [{partition}] at {offset} without a validated start position"
        )
    if offset <= expected:
        # A stale EOF notification can arrive for an already-validated
        # position; it carries no new sparse tail.
        return False
    # The EOF event's offset is the broker-confirmed next fetch position.
    # Everything from the last handled position up to it is a sparse tail
    # (transaction marker or compaction gap) even if no later record arrives.
    if sparse_spans is not None:
        sparse_spans.append((topic, partition, expected, offset - 1))
    else:
        recovery.record_sparse_range(
            topic,
            partition,
            first_offset=expected,
            last_offset=offset - 1,
            source_confirmed=True,
        )
    expected_offsets[key] = offset
    return True


def _sparse_proof_covers(spans, first: int, last: int) -> bool:
    """Whether source-confirmed sparse spans cover every offset in [first, last]."""
    if first > last:
        return True
    cursor = first
    for span_first, span_last in sorted(spans):
        if span_last < cursor:
            continue
        if span_first > cursor:
            return False
        cursor = int(span_last) + 1
        if cursor > last:
            return True
    return False


def _expected_recovery_stream_identity(recovery) -> str | None:
    scope = getattr(recovery, "scope", None)
    scope_identity = getattr(scope, "stream_identity", None) if scope is not None else None
    if scope_identity is not None:
        return scope_identity
    return getattr(recovery, "stream_identity", None)


def _verify_recovery_stream_identity(recovery, admin, topics: Iterable[str]) -> None:
    expected = _expected_recovery_stream_identity(recovery)
    if expected is None:
        return
    for topic in sorted({str(topic) for topic in topics}):
        actual = consumer.resolve_stream_identity(admin, topic)
        if actual != expected:
            raise recovery_mod.UnsupportedRecoveryTransformError(
                f"Kafka stream identity for {topic!r} changed from {expected!r} to {actual!r}; "
                "refusing to commit offsets for a replacement topic"
            )


def _seed_recovery_checkpoints(recovery, kafka, cfg=None, admin=None) -> dict[tuple[str, int], int]:
    """Align Kafka offsets and fetch positions with the durable ledger.

    The ledger is authoritative for an existing scope: a partition with a
    ledger checkpoint is validated against the broker's [low, high]
    watermarks, committed and explicitly seeked to it (never advanced
    without seeking). A partition with no ledger checkpoint is refused if
    Kafka already has a committed offset for it, because that offset may
    belong to another table incarnation sharing the group id — including
    before the first table bind, when the controller has no scope yet. A
    fresh partition with neither is positioned explicitly at the broker's
    low watermark under the earliest policy; starting from latest is
    refused rather than silently skipping retained input. Saved bootstrap
    positions are validated against the current broker range and any
    retention gap must be covered by source-confirmed sparse proof. Every
    exception propagates: a partial seed must stop startup rather than
    silently continue from an unverified position.

    Returns the validated next-to-fetch position for every assigned
    partition, which the consume loop uses to detect gaps and tombstones.
    """
    if recovery is None:
        return {}
    assigned = kafka.assignment()
    if cfg is None:
        if not assigned:
            return {}
        raise RuntimeError("recovery seed requires config to validate fetch positions")
    if not assigned:
        # Recovery-mode consumer creation defers the first assignment until
        # the seed validates every position. Derive the configured partitions
        # here so no fetch can start below a retained topic's low watermark.
        assigned = [TopicPartition(cfg.topic, p) for p in consumer.configured_partitions(cfg)]
        if not assigned:
            return {}
    if admin is None:
        admin = consumer.make_admin_client(cfg)
    assigned_topics = sorted({tp.topic for tp in assigned})

    def verify_stream_identity() -> None:
        _verify_recovery_stream_identity(recovery, admin, assigned_topics)

    verify_stream_identity()
    watermarks = consumer.query_watermarks(admin, assigned)
    committed = kafka.committed(assigned, timeout=10)
    committed_by_key: dict[tuple[str, int], int] = {}
    seen_committed: set[tuple[str, int]] = set()
    for tp in committed:
        if getattr(tp, "error", None) is not None:
            raise RuntimeError(f"recovery seed: committed() failed for {tp.topic} [{tp.partition}]: {tp.error}")
        key = (tp.topic, tp.partition)
        seen_committed.add(key)
        if tp.offset >= 0:
            committed_by_key[key] = tp.offset
    for tp in assigned:
        if (tp.topic, tp.partition) not in seen_committed:
            raise RuntimeError(
                f"recovery seed: committed() returned no result for {tp.topic} [{tp.partition}]; "
                "cannot verify its starting position"
            )
    checkpointed = [
        (tp.topic, tp.partition) for tp in assigned if recovery.checkpoint(tp.topic, tp.partition) is not None
    ]
    if checkpointed:
        recovery.advance_checkpoints(checkpointed)
    ledger_offsets = recovery.checkpoint_offsets()
    to_commit = []
    to_seek = []
    positions: dict[tuple[str, int], int] = {}
    fresh_seeks = 0
    bootstrap_positions: dict[tuple[str, int], tuple[int, int]] = {}
    bootstrap_sparse: dict[tuple[str, int], list[tuple[int, int]]] = {}
    bootstrap_loaded = False
    for tp in assigned:
        key = (tp.topic, tp.partition)
        watermark = watermarks.get(tp.partition)
        if watermark is None:
            raise RuntimeError(
                f"recovery seed: no broker watermark for {tp.topic} [{tp.partition}]; "
                "refusing to choose a fetch position without validating it"
            )
        low, high = watermark
        if low < 0 or high < low:
            raise RuntimeError(f"recovery seed: invalid broker range [{low}, {high}] for {tp.topic} [{tp.partition}]")
        ledger_offset = ledger_offsets.get(key)
        kafka_offset = committed_by_key.get(key, -1)
        if ledger_offset is None:
            if kafka_offset >= 0:
                raise RuntimeError(
                    f"recovery seed: Kafka group has committed offset {kafka_offset} for "
                    f"{tp.topic} [{tp.partition}] but the ledger has no checkpoint for this "
                    "destination scope; refusing to seed a new destination from another incarnation's group"
                )
            if cfg.auto_offset_reset != "earliest":
                raise RuntimeError(
                    f"recovery seed: no ledger checkpoint and no committed offset for {tp.topic} "
                    f"[{tp.partition}]; auto.offset.reset={cfg.auto_offset_reset!r} would start from "
                    "the latest offset and skip retained input, refusing to start from latest"
                )
            if not bootstrap_loaded:
                bootstrap_positions = recovery.bootstrap_fetch_positions()
                bootstrap_sparse = recovery.bootstrap_sparse_ranges()
                bootstrap_loaded = True
            saved_bootstrap = bootstrap_positions.get(key)
            if saved_bootstrap is not None:
                saved_start = int(saved_bootstrap[0])
                if saved_start > high:
                    raise RuntimeError(
                        f"recovery seed: saved bootstrap start {saved_start} on {tp.topic} [{tp.partition}] "
                        f"is outside the broker range [{low}, {high}]; refusing to seek to an unverified position"
                    )
                if low > saved_start and not _sparse_proof_covers(bootstrap_sparse.get(key, ()), saved_start, low - 1):
                    raise RuntimeError(
                        f"recovery seed: broker low watermark {low} on {tp.topic} [{tp.partition}] is past "
                        f"the saved bootstrap start {saved_start} without source-confirmed sparse proof "
                        f"for offsets {saved_start}-{low - 1}; refusing to skip unproven offsets"
                    )
                start = low if low > saved_start else saved_start
            else:
                start = low
            to_seek.append(TopicPartition(tp.topic, tp.partition, start))
            positions[key] = start
            fresh_seeks += 1
            continue
        if ledger_offset < low or ledger_offset > high:
            raise RuntimeError(
                f"recovery seed: ledger checkpoint {ledger_offset} on {tp.topic} [{tp.partition}] "
                f"is outside the broker range [{low}, {high}]; refusing to seek to an unverified position"
            )
        if kafka_offset > ledger_offset:
            raise RuntimeError(
                f"Kafka committed offset {kafka_offset} on {tp.topic} [{tp.partition}] is ahead of the "
                f"recovery ledger checkpoint {ledger_offset}; coverage is uncertain, refusing to skip "
                "the unproven range"
            )
        if ledger_offset > kafka_offset:
            to_commit.append(TopicPartition(tp.topic, tp.partition, ledger_offset))
        to_seek.append(TopicPartition(tp.topic, tp.partition, ledger_offset))
        positions[key] = ledger_offset
    if to_commit:
        verify_stream_identity()
        result = kafka.commit(offsets=to_commit, asynchronous=False)
        failures = _commit_partition_errors(result)
        if failures:
            raise RuntimeError("recovery seed: Kafka offset commit failed for " + "; ".join(failures))
        log.info("Recovery ledger: advanced %d Kafka offset(s) to durable checkpoints", len(to_commit))
    if to_seek:
        verify_stream_identity()
        assign = getattr(kafka, "assign", None)
        if assign is not None:
            # Reassign with the validated positions instead of seek():
            # librdkafka rejects seek() while a partition assigned with
            # OFFSET_STORED has no resolved stored offset (the recovery
            # mode reset policy deliberately has no fallback).
            assign([TopicPartition(tp.topic, tp.partition, positions[(tp.topic, tp.partition)]) for tp in assigned])
        else:
            seek = getattr(kafka, "seek", None)
            if seek is None:
                raise RuntimeError("recovery seed: consumer cannot seek to a validated starting position")
            for tp in to_seek:
                seek(tp)
        log.info(
            "Recovery ledger: positioned %d partition(s) at validated offsets (%d fresh at broker low)",
            len(to_seek),
            fresh_seeks,
        )
    for tp in assigned:
        key = (tp.topic, tp.partition)
        _, high = watermarks[tp.partition]
        recovery.record_fetch_positions(
            tp.topic,
            tp.partition,
            start_offset=positions[key],
            next_position=high,
        )
    return positions


def main():
    logging_config.setup_stdout()
    try:
        __version__ = version("millpond")
    except PackageNotFoundError:
        __version__ = "0.0.0+unknown"
    log.info("millpond %s starting", __version__)

    # Initialize close-targets to None so the finally block doesn't NameError
    # if a startup step (DuckLakeSink, kafka.create, server.start) raises.
    http = None
    sink = None
    kafka = None
    logger_provider = None
    include_source = None
    recovery = None

    cfg = config.load()
    recovery_state_path = getattr(cfg, "recovery_state_path", None)
    recovery_enabled = isinstance(recovery_state_path, str) and bool(recovery_state_path)
    if recovery_enabled and (
        cfg.destination != "hoglake" or cfg.filter_keep_field is not None or cfg.filter_drop_field is not None
    ):
        raise RuntimeError("MILLPOND_RECOVERY_STATE_PATH is supported only for native Hoglake without record filters")
    if recovery_enabled and cfg.replica_count != 1:
        raise RuntimeError(
            "MILLPOND_RECOVERY_STATE_PATH requires REPLICA_COUNT=1: destination-scoped ownership "
            "fencing is not partition-aware across replicas"
        )
    if _staged_receipts_dsn(cfg) is not None and not recovery_enabled:
        raise RuntimeError(
            "staged receipt publication requires durable recovery; configure MILLPOND_RECOVERY_STATE_PATH"
        )
    # metrics.init() FIRST so a failure in OTLP setup (DNS lookup at
    # OTLPLogExporter construction, malformed token, etc.) doesn't take
    # out the /metrics endpoint — operators still get the writer's
    # Prometheus axis to triage the failure.
    metrics.init(f"{cfg.topic}-{cfg.table_label}", broker_source=cfg.broker_source)
    # OTLP/HTTP export to PostHog Logs. Returns None when
    # cfg.posthog_project_token is unset (default for local dev). The
    # provider is flushed on the shutdown path so in-flight batches
    # make it out before the process exits.
    logger_provider = logging_config.attach_posthog_otlp(cfg)

    staged_mode = _staged_receipts_dsn(cfg) is not None
    pending: list[pa.Table] = []
    staged_pending = staged.StagedConversionBuffer()
    staged_deferred: list[
        tuple[
            pa.Table,
            dict[tuple[str, int], tuple[int, int]],
            list[tuple[str, int, int]],
            tuple[str, ...],
        ]
    ] = []
    staged_draining_deferred = False
    pending_bytes = 0
    pending_records = 0
    # (topic, partition) -> (first, last) offset held in the pending
    # buffer. The high end is what gets committed to Kafka; BOTH ends are
    # what name the flush for an idempotent destination (see
    # _sink_write_kwargs — a name that omits the low end is a name a
    # rewound partition can collide with).
    offsets: dict[tuple[str, int], tuple[int, int]] = {}
    pending_deliveries: list[tuple[str, int, int] | tuple[str, int, int, str]] = []
    expected_offsets: dict[tuple[str, int], int] = {}
    sparse_progress: set[tuple[str, int]] = set()
    staged_buffer = _StagedConversionBuffer()
    last_flush = time.monotonic()
    last_lag_sample = 0.0  # force immediate first sample
    last_heartbeat = time.monotonic()
    loop_error: BaseException | None = None

    try:
        http = server.start(cfg.http_port)
        server.health.mark_started()
        log.info("Health server started, probes passing")

        # No connection recovery logic — if the destination fails, the pod
        # crashes and K8s restarts it. Reconnection adds complexity for no
        # benefit when the restart path already handles offset replay correctly.
        stream_identity = None
        if recovery_enabled:
            identity_admin = consumer.make_admin_client(cfg)
            stream_identity = consumer.resolve_stream_identity(identity_admin, cfg.topic)
        sink = _build_sink(cfg, stream_identity=stream_identity)
        log.info("Sink ready: destination=%s table=%s", cfg.destination, cfg.table_label)
        if recovery_enabled:
            require_capabilities = getattr(sink, "require_recovery_capabilities", None)
            if require_capabilities is not None:
                require_capabilities()
            recovery = recovery_mod.RecoveryController.open(
                recovery_state_path,
                sink,
                owner_id=f"{cfg.table_label}-{cfg.ordinal}-{uuid.uuid4().hex}",
                stream_identity=stream_identity,
            )
            if recovery.scope is not None:
                log.info(
                    "Recovery ledger ready: scope=%s generation=%s",
                    recovery.scope.key[:12],
                    recovery.token.generation if recovery.token is not None else None,
                )
        kafka = consumer.create(cfg)
        lag_admin = consumer.make_admin_client(cfg)

        def verify_runtime_commit(tp_offsets):
            if recovery is not None:
                _verify_recovery_stream_identity(recovery, lag_admin, [tp.topic for tp in tp_offsets])

        log.info("Kafka consumer created")
        if recovery is not None:
            expected_offsets = _seed_recovery_checkpoints(recovery, kafka, cfg, lag_admin)
            consume_bootstrap = getattr(recovery, "consume_bootstrap_sparse", None)
            if callable(consume_bootstrap):
                consume_bootstrap()
        backpressure.init(cfg.consume_batch_size)

        # Include-values source: what the filter reads each batch. In
        # authoritative mode start() BLOCKS until the first successful
        # poll (a halt is recoverable from Kafka; running on a stale
        # bootstrap silently drops records). The mode gauge is what lets
        # fleet-level queries (shadow-flip gate, staleness alerts) tell
        # which replicas actually run which source.
        include_source = include_values.build(cfg)
        metrics.include_values_mode.labels(mode=include_source.mode).set(1)
        include_source.start()
        log.info(
            "Include-values source started (mode=%s, url=%s)",
            include_source.mode,
            cfg.include_values_url,
        )

        shutdown = False

        def on_signal(signum, _frame):
            nonlocal shutdown
            log.info("Received signal %s, shutting down", signal.Signals(signum).name)
            shutdown = True

        signal.signal(signal.SIGTERM, on_signal)
        signal.signal(signal.SIGINT, on_signal)

        log.info("millpond ready, entering main loop")

        def append_staged(
            table: pa.Table,
            table_offsets: dict[tuple[str, int], tuple[int, int]],
            deliveries: list[tuple[str, int, int]],
            copy_ids: tuple[str, ...],
        ) -> None:
            nonlocal pending_bytes, pending_records
            if staged_deferred or staged_pending.would_exceed_projection(table):
                staged_deferred.append((table, table_offsets, deliveries, copy_ids))
                return
            if recovery is not None:
                pending_deliveries.extend(
                    (topic, partition, offset, copy_id)
                    for (topic, partition, offset), copy_id in zip(deliveries, copy_ids, strict=True)
                )
            staged_pending.add(staged.StagedConversion(table=table))
            _merge_offset_ranges(offsets, table_offsets)
            pending_bytes += table.nbytes
            pending_records += len(table)
            metrics.pending_bytes.set(pending_bytes)

        def accept_staged_table(
            table: pa.Table | None,
            table_offsets: dict[tuple[str, int], tuple[int, int]],
            deliveries: list[tuple[str, int, int]],
            copy_ids: tuple[str, ...],
        ) -> None:
            if table is not None and len(table) > 0:
                if len(copy_ids) != len(deliveries):
                    raise staged.StagingConversionHeld(
                        f"holding staged conversion of {len(deliveries)} message(s): "
                        f"converted {len(copy_ids)} copy identities"
                    )
                append_staged(table, table_offsets, deliveries, copy_ids)
            elif table_offsets:
                _merge_offset_ranges(offsets, table_offsets)

        def promote_deferred_staged(*, allow_single: bool = False) -> None:
            nonlocal pending_bytes, pending_records, staged_draining_deferred
            promoted = False
            while staged_deferred:
                next_table, next_offsets, next_deliveries, next_copy_ids = staged_deferred[0]
                if staged_pending.would_exceed_projection(next_table) and (pending_records > 0 or not allow_single):
                    break
                staged_deferred.pop(0)
                if recovery is not None:
                    pending_deliveries.extend(
                        (topic, partition, offset, copy_id)
                        for (topic, partition, offset), copy_id in zip(next_deliveries, next_copy_ids, strict=True)
                    )
                staged_pending.add(staged.StagedConversion(table=next_table))
                _merge_offset_ranges(offsets, next_offsets)
                pending_bytes += next_table.nbytes
                pending_records += len(next_table)
                promoted = True
            if promoted:
                staged_draining_deferred = True
            elif not staged_deferred:
                staged_draining_deferred = False
            metrics.pending_bytes.set(pending_bytes)

        def buffered_resume_offsets() -> dict[tuple[str, int], tuple[int, int]]:
            resume = dict(offsets)
            for _table, deferred_offsets, _deliveries, _copy_ids in staged_deferred:
                _merge_offset_ranges(resume, deferred_offsets)
            _merge_offsets(resume, staged_buffer.deliveries)
            return resume

        def staged_retained_bytes() -> int:
            return pending_bytes + sum(entry[0].nbytes for entry in staged_deferred)

        def service_staged_kafka() -> None:
            """Keep Kafka serviced between bounded flushes without a full poll.

            Fetches at most one message so liveness advances and any message
            returned is retained in the staged buffer until its own flush.
            Recovery position tracking and sparse evidence follow the same
            rules as a normal poll so a service fetch cannot create a false
            gap for a later poll.
            """
            service_msgs = kafka.consume(num_messages=1, timeout=0.0)
            server.health.record_poll()
            sparse_spans: list[tuple[str, int, int, int]] = []
            for msg in service_msgs:
                error = msg.error()
                if error:
                    if _is_partition_eof(error):
                        if recovery is not None:
                            if _recovery_partition_eof(
                                recovery,
                                msg,
                                expected_offsets,
                                sparse_spans=sparse_spans,
                            ):
                                sparse_progress.add((msg.topic(), msg.partition()))
                        continue
                    metrics.errors_total.labels(type="kafka").inc()
                    log.warning("Kafka error: %s", error)
                    if recovery is not None:
                        raise recovery_mod.UnsupportedRecoveryTransformError(
                            f"Kafka position error in recovery mode for {msg.topic()} [{msg.partition()}]: {error}"
                        )
                    continue
                metrics.records_consumed_total.labels(partition=str(msg.partition())).inc()
                if recovery is not None:
                    if _recovery_message_position(recovery, msg, expected_offsets, sparse_spans=sparse_spans):
                        sparse_progress.add((msg.topic(), msg.partition()))
                if msg.value() is not None:
                    staged_buffer.add(msg.value(), msg.topic(), msg.partition(), msg.offset())
                elif recovery is not None:
                    sparse_spans.append((msg.topic(), msg.partition(), msg.offset(), msg.offset()))
                    sparse_progress.add((msg.topic(), msg.partition()))
            if recovery is not None and sparse_spans:
                _verify_recovery_stream_identity(recovery, lag_admin, [span[0] for span in sparse_spans])
                recovery.record_sparse_ranges(sparse_spans, source_confirmed=True)

        hold = _FlushHold()
        sink_hold_active = False

        def drain_staged_conversion() -> bool:
            """Convert buffered staged deliveries in budget-sized chunks.

            Returns False when a chunk holds conversion; converted chunks stay
            in the pending/deferred buffers with their offsets, and the raw
            tail remains in staged_buffer for a later retry. Stops converting
            once retained Arrow bytes reach the flush target so one poll
            cannot expand past the byte budget in a single drain.
            """
            nonlocal last_lag_sample
            while staged_buffer.held:
                if (pending_records > 0 or staged_deferred) and staged_retained_bytes() >= cfg.flush_size:
                    break
                table_offsets: dict[tuple[str, int], tuple[int, int]] = {}
                chunk_deliveries: list[tuple[str, int, int]] = []
                validated_copy_ids: list[str] = []
                try:
                    table = _convert_staged_buffer(
                        staged_buffer,
                        sink,
                        cfg,
                        table_offsets,
                        copy_ids_out=validated_copy_ids,
                        deliveries_out=chunk_deliveries,
                    )
                except sink_mod.FlushHeld as held:
                    now = time.monotonic()
                    hold.enter(kafka, held, now)
                    if now - last_lag_sample >= _LAG_SAMPLE_INTERVAL_S:
                        _update_lag_metrics(
                            kafka,
                            lag_admin,
                            _staged_hold_lag_positions(offsets, staged_buffer.deliveries),
                            cfg.auto_offset_reset,
                        )
                        last_lag_sample = now
                    return False
                accept_staged_table(
                    table,
                    table_offsets,
                    chunk_deliveries,
                    tuple(validated_copy_ids),
                )
            return True

        while not shutdown:
            now = time.monotonic()
            if staged_mode and staged_buffer.held and not hold.blocks(now):
                if drain_staged_conversion() and not sink_hold_active:
                    hold.release(
                        kafka,
                        buffered_resume_offsets(),
                        now,
                        recovery_positions=expected_offsets if recovery is not None else None,
                    )
            remaining = cfg.flush_interval_s - (time.monotonic() - last_flush)
            held_wait = hold.wait_s(time.monotonic())
            if held_wait is not None:
                # Held: the flush triggers already fired and stay fired;
                # what decides the next attempt is the hold's clock.
                remaining = held_wait
            staged_backlog = (
                staged_mode
                and not sink_hold_active
                and not hold.blocks(time.monotonic())
                and (
                    staged_buffer.held
                    or bool(staged_deferred)
                    or staged_draining_deferred
                    or (pending_records > 0 and pending_bytes >= cfg.flush_size)
                )
            )
            if staged_backlog:
                service_staged_kafka()
                msgs = []
            else:
                timeout = _consume_timeout(remaining)
                batch_size = backpressure.compute_batch_size(pending_bytes, cfg.flush_size)
                msgs = kafka.consume(num_messages=batch_size, timeout=timeout)
                server.health.record_poll()

            now = time.monotonic()
            if now - last_heartbeat >= _HEARTBEAT_INTERVAL_S:
                log.info(
                    "Heartbeat: pending=%d records (%d bytes), partitions=%d",
                    pending_records,
                    pending_bytes,
                    len(offsets),
                )
                last_heartbeat = now

            if staged_mode and staged_buffer.held and not hold.blocks(now):
                if drain_staged_conversion() and not sink_hold_active:
                    hold.release(
                        kafka,
                        buffered_resume_offsets(),
                        now,
                        recovery_positions=expected_offsets if recovery is not None else None,
                    )

            if msgs:
                values = []
                sparse_spans: list[tuple[str, int, int, int]] = []
                deliveries = []
                for msg in msgs:
                    error = msg.error()
                    if error:
                        if _is_partition_eof(error):
                            if recovery is not None:
                                if _recovery_partition_eof(
                                    recovery,
                                    msg,
                                    expected_offsets,
                                    sparse_spans=sparse_spans,
                                ):
                                    sparse_progress.add((msg.topic(), msg.partition()))
                            continue
                        metrics.errors_total.labels(type="kafka").inc()
                        log.warning("Kafka error: %s", error)
                        if recovery is not None:
                            raise recovery_mod.UnsupportedRecoveryTransformError(
                                f"Kafka position error in recovery mode for {msg.topic()} [{msg.partition()}]: {error}"
                            )
                        continue
                    metrics.records_consumed_total.labels(partition=str(msg.partition())).inc()
                    if recovery is not None:
                        if _recovery_message_position(recovery, msg, expected_offsets, sparse_spans=sparse_spans):
                            sparse_progress.add((msg.topic(), msg.partition()))
                    if msg.value() is not None:
                        values.append(msg.value())
                        if staged_mode:
                            deliveries.append((msg.topic(), msg.partition(), msg.offset()))
                        else:
                            key = (msg.topic(), msg.partition())
                            offset = msg.offset()
                            first, last = offsets.get(key, (offset, offset))
                            offsets[key] = (min(first, offset), max(last, offset))
                            if recovery is not None:
                                pending_deliveries.append((msg.topic(), msg.partition(), offset))
                    elif recovery is not None:
                        sparse_spans.append((msg.topic(), msg.partition(), msg.offset(), msg.offset()))
                        sparse_progress.add((msg.topic(), msg.partition()))
                if recovery is not None and sparse_spans:
                    _verify_recovery_stream_identity(
                        recovery,
                        lag_admin,
                        [span[0] for span in sparse_spans],
                    )
                    recovery.record_sparse_ranges(sparse_spans, source_confirmed=True)

                if values:
                    if staged_mode:
                        for value, delivery in zip(values, deliveries, strict=True):
                            staged_buffer.add(value, *delivery)
                        if not hold.blocks(time.monotonic()):
                            if not drain_staged_conversion():
                                continue
                    else:
                        skipped = 0
                        table = _convert_batch(values, sink)
                        if table is None:
                            skipped = len(values)
                            metrics.records_skipped_total.labels(reason="json_parse").inc(skipped)
                            if recovery is not None:
                                raise recovery_mod.UnsupportedRecoveryTransformError(
                                    "recovery requires row-preserving conversion; malformed records "
                                    "cannot be proven published per offset"
                                )
                        else:
                            skipped = len(values) - len(table)
                            table = _coerce_columns(table, cfg)
                            table = _apply_filter(table, cfg, include_source.current())
                            table = _apply_drop_filter(table, cfg)
                            if skipped > 0:
                                metrics.records_skipped_total.labels(reason="json_parse").inc(skipped)
                            if recovery is not None and (skipped > 0 or len(table) != len(values)):
                                raise recovery_mod.UnsupportedRecoveryTransformError(
                                    "recovery requires a row-preserving transformation; "
                                    "skipped/filtered records cannot be credited per offset"
                                )
                            if len(table) > 0:
                                pending.append(table)
                                pending_bytes += table.nbytes
                                pending_records += len(table)
                                metrics.pending_bytes.set(pending_bytes)

            if staged_mode and staged_buffer.held and hold.active and not sink_hold_active:
                now = time.monotonic()
                if now - last_lag_sample >= _LAG_SAMPLE_INTERVAL_S:
                    _update_lag_metrics(
                        kafka,
                        lag_admin,
                        _staged_hold_lag_positions(offsets, staged_buffer.deliveries),
                        cfg.auto_offset_reset,
                    )
                    last_lag_sample = now
                continue

            # Check flush triggers
            elapsed = time.monotonic() - last_flush
            size_triggered = pending_bytes >= cfg.flush_size
            time_triggered = elapsed >= cfg.flush_interval_s
            projection_triggered = staged_mode and (bool(staged_deferred) or staged_draining_deferred)
            should_flush = (
                pending_records > 0
                and (size_triggered or time_triggered or projection_triggered or sink_hold_active)
                and not hold.blocks(time.monotonic())
            )

            if should_flush:
                trigger = "size" if size_triggered or projection_triggered else "time"
                if hold.active:
                    # Re-read whatever an operator changed since the last
                    # attempt (for hoglake: the columns an ALTER added).
                    # A sink may offer a cheaper refresh for this than a
                    # full reset (hoglake keeps its resolved table handle
                    # and skips the totals-scanning resolve).
                    getattr(sink, "refresh_for_held_retry", sink.reset_caches)()
                try:
                    if staged_mode:
                        consolidated = staged_pending.consolidate()
                    else:
                        consolidated = pa.concat_tables(pending, promote_options="default")
                    _flush(
                        sink,
                        cfg,
                        kafka,
                        consolidated,
                        pending_bytes,
                        pending_records,
                        offsets,
                        elapsed,
                        trigger,
                        recovery=recovery,
                        pending_deliveries=pending_deliveries,
                        commit_verify=verify_runtime_commit,
                    )
                except sink_mod.FlushHeld as held:
                    # Nothing published, nothing committed: keep the
                    # pending batch and its offsets exactly as they are.
                    now = time.monotonic()
                    hold.enter(kafka, held, now)
                    sink_hold_active = True
                    if now - last_lag_sample >= _LAG_SAMPLE_INTERVAL_S:
                        _update_lag_metrics(kafka, lag_admin, _held_lag_positions(offsets), cfg.auto_offset_reset)
                        last_lag_sample = now
                    continue
                hold.release(
                    kafka,
                    buffered_resume_offsets(),
                    time.monotonic(),
                    recovery_positions=expected_offsets if recovery is not None else None,
                )
                sink_hold_active = False

                # Sample lag metrics periodically, not on every flush
                now = time.monotonic()
                if now - last_lag_sample >= _LAG_SAMPLE_INTERVAL_S:
                    tp_offsets = [
                        TopicPartition(topic, partition, last + 1)
                        for (topic, partition), (_first, last) in offsets.items()
                    ]
                    _update_lag_metrics(kafka, lag_admin, tp_offsets, cfg.auto_offset_reset)
                    last_lag_sample = now

                for key in offsets:
                    sparse_progress.discard(key)
                pending.clear()
                staged_pending.clear()
                pending_bytes = 0
                pending_records = 0
                offsets.clear()
                pending_deliveries.clear()
                metrics.pending_bytes.set(0)
                last_flush = time.monotonic()
                if staged_mode:
                    promote_deferred_staged()

            if recovery is not None and recovery.token is not None and sparse_progress:
                _commit_sparse_progress(
                    recovery,
                    kafka,
                    sparse_progress,
                    offsets,
                    verify=verify_runtime_commit,
                )

    except Exception as exc:
        loop_error = exc
        log.exception("Fatal error in main loop")
        raise
    finally:
        # Stop the include-values poll thread first — it's daemonized so
        # this is cosmetic on crash paths, but a clean shutdown shouldn't
        # leave it racing the final flush.
        if include_source is not None:
            include_source.stop()
        if staged_mode and staged_buffer.held:
            log.warning(
                "Shutting down with %d staged message(s) held in conversion; their offsets stay uncommitted",
                len(staged_buffer.values),
            )
        if staged_mode and not staged_buffer.held and staged_deferred:
            promote_deferred_staged(allow_single=True)
            if staged_deferred:
                log.warning(
                    "Shutting down with %d staged batch(es) deferred by projection budget; "
                    "their offsets stay uncommitted",
                    len(staged_deferred),
                )

        # Final flush only makes sense if both sink and kafka were created;
        # if startup failed earlier, there's no consumed data to flush.
        decision = _final_flush_decision(pending_records, loop_error, sink is not None and kafka is not None)
        if decision == "flush" and staged_mode and staged_buffer.held:
            log.error(
                "Skipping final flush: %d staged message(s) are held in conversion; "
                "offsets not committed, it replays from Kafka on restart",
                len(staged_buffer.values),
            )
        elif decision == "skip":
            log.error(
                "Skipping final flush: the pending batch (%d records) failed permanently; "
                "offsets not committed, it replays from Kafka on restart",
                pending_records,
            )
        elif decision == "flush":
            try:
                if staged_mode:
                    consolidated = staged_pending.consolidate()
                    record_count = len(consolidated.table) if consolidated.table is not None else 0
                else:
                    consolidated = pa.concat_tables(pending, promote_options="default")
                    record_count = len(consolidated)
                elapsed = time.monotonic() - last_flush
                log.info("Final flush: %d records, %d bytes", record_count, pending_bytes)
                # `final`, not the "time" default: this flush is the one
                # SIGTERM caused, and it is the flush an operator looks
                # for when reconciling what a pod wrote before it went
                # away. It names itself in the hoglake snapshot's commit
                # message and in `batches_flushed_total{trigger=}`,
                # which until now counted it as an ordinary interval
                # flush.
                _flush(
                    sink,
                    cfg,
                    kafka,
                    consolidated,
                    pending_bytes,
                    pending_records,
                    offsets,
                    elapsed,
                    "final",
                    recovery=recovery,
                    pending_deliveries=pending_deliveries,
                    commit_verify=verify_runtime_commit,
                )
            except sink_mod.FlushHeld as held:
                log.warning("Final flush held (%s); offsets not committed, it replays from Kafka on restart", held)
            except Exception:
                log.exception("Final flush failed — data safe in Kafka, will replay on restart")

        # Close in reverse-startup order. Each close is guarded so a partial
        # startup (e.g. DuckLakeSink raised) doesn't NameError its way through here.
        if kafka is not None:
            log.info("Closing consumer")
            try:
                kafka.close()
            except Exception:
                log.exception("Kafka consumer close failed")
        if recovery is not None:
            try:
                recovery.close()
            except Exception:
                log.exception("Recovery ledger close failed")
        if sink is not None:
            try:
                sink.close()
            except Exception:
                log.exception("Sink close failed")
        if http is not None:
            try:
                http.shutdown()
            except Exception:
                log.exception("HTTP server shutdown failed")
        if logger_provider is not None:
            # Flush the OTLP batch processor so in-flight log records
            # make it to PostHog Logs before the process exits.
            try:
                logger_provider.shutdown()
            except Exception:
                log.exception("OTLP logger provider shutdown failed")
        log.info("millpond shutdown complete")

    return 0


def run() -> None:
    """The process entry point: main(), then exit without the interpreter's
    atexit hooks or finalizers.

    By the time main() returns or raises, offsets are committed and the
    sink, consumer and logger provider are closed; nothing is left to run.
    What used to run next is pyarrow's atexit S3 finalization, and with
    web-identity credentials (IRSA) and an S3FileSystem still alive it
    never returns (apache/arrow#50188): every hoglake pod sat out its
    whole termination grace period after "shutdown complete" and was
    SIGKILLed. It cannot be bounded from Python either: the finalize call
    holds the GIL while it blocks. So it is not run at all.

    Exit codes follow `sys.exit(main())`: main()'s return value, a
    SystemExit's code (its message printed), 130 for KeyboardInterrupt,
    1 with a traceback for any other uncaught error."""
    code = 1
    try:
        code = main() or 0
    except SystemExit as e:
        if e.code is None or isinstance(e.code, int):
            code = e.code or 0
        else:
            print(e.code, file=sys.stderr)
            code = 1
    except KeyboardInterrupt:
        import traceback

        traceback.print_exc()
        code = 130
    except BaseException:
        import traceback

        traceback.print_exc()
        code = 1
    finally:
        try:
            # Plain stream handlers only: the OTLP handler's provider is
            # already shut down, and flushing it is not guaranteed to return.
            for handler in logging.getLogger().handlers:
                if type(handler) is logging.StreamHandler:
                    try:
                        handler.flush()
                    except Exception:
                        pass
            for stream in (sys.stdout, sys.stderr):
                try:
                    stream.flush()
                except Exception:
                    pass
        finally:
            # Unconditional: a flush that raises (a broken pipe, a closed
            # stream) must not hand the exit back to the interpreter.
            os._exit(code)


if __name__ == "__main__":
    run()
