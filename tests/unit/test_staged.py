"""Unit tests for staged row conversion, identity, receipt join and staged sink."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import patch

import orjson
import pyarrow as pa
import pytest

from millpond import arrow_converter, staged
from millpond.sink import FlushHeld
from millpond.staged import (
    COPY_ID_COLUMN,
    INSERTED_AT_COLUMN,
    INSERTED_AT_TYPE,
    SOURCE_ID_COLUMN,
    SOURCE_INSERTED_AT_VERSION_COLUMN,
    SOURCE_INSERTED_AT_VERSION_TYPE,
    Receipt,
    ReceiptKey,
    StagedSink,
    StagingEvidenceHeld,
    join_receipts,
    receipt_keys,
)

CLOCK_A = datetime(2026, 3, 1, 12, 0, 0, 123456, tzinfo=UTC)
CLOCK_B = datetime(2026, 3, 1, 12, 0, 1, 654321, tzinfo=UTC)
VERSION_KEY = "_source_inserted_at_version"


def _message(**overrides) -> bytes:
    record = {
        "uuid": "11111111-1111-1111-1111-111111111111",
        "event": "$pageview",
        "team_id": 7,
        "source_id": "source-1",
        "copy_id": "copy-1",
    }
    record.update(overrides)
    return orjson.dumps(record)


def _nested_message(depth: int, **overrides) -> bytes:
    record = {
        "uuid": "11111111-1111-1111-1111-111111111111",
        "event": "$pageview",
        "team_id": 7,
        "source_id": "source-1",
        "copy_id": "copy-1",
    }
    record.update(overrides)
    base = orjson.dumps(record)
    return base[:-1] + b',"x":' + b"[" * depth + b"0" + b"]" * depth + b"}"


def _receipt(**overrides) -> dict:
    receipt = {
        "team_id": 7,
        "target_generation": "events-v1",
        "source_id": "source-1",
        "copy_id": "copy-1",
        "inserted_at": CLOCK_A,
        VERSION_KEY: 1,
    }
    receipt.update(overrides)
    return receipt


class _FakeSink:
    def __init__(self, generation="events-v1"):
        self.writes = []
        self.reset_count = 0
        self.closed = False
        self.generation = generation
        self.prepared_schemas = []
        self.required_columns = frozenset()
        self.required_when_present = frozenset()
        self.is_retryable = lambda exc: False

    def require_columns(self, columns):
        self.required_columns = dict(columns) if isinstance(columns, dict) else frozenset(columns)

    def require_columns_when_present(self, columns):
        self.required_when_present = frozenset(columns)

    def prepare_staged_generation(self, schema):
        self.prepared_schemas.append(schema)
        return self.generation

    def staged_generation(self):
        return self.generation

    def write(self, batch, *, expected_table_uuid=None, **kwargs):
        if expected_table_uuid is not None:
            kwargs["expected_table_uuid"] = expected_table_uuid
        self.writes.append((batch, kwargs))
        return batch.num_rows

    def reset_caches(self):
        self.reset_count += 1

    def close(self):
        self.closed = True


class TestStagedConversion:
    def test_conversion_preserves_identity_and_uses_normal_converter(self):
        messages = [
            _message(
                uuid="aaaaaaaa-1111-1111-1111-111111111111",
                source_id="source-a",
                copy_id="copy-a",
                properties={"plan": "pro", "nested": {"x": 1}},
                score=3,
            ),
            _message(
                uuid="bbbbbbbb-2222-2222-2222-222222222222",
                source_id="source-b",
                copy_id="copy-b",
                properties={"plan": "free"},
                score=4,
            ),
        ]

        result = staged.convert(messages)

        assert result.rejections == (None, None)
        table = result.table
        assert table is not None
        assert table.column(SOURCE_ID_COLUMN).to_pylist() == ["source-a", "source-b"]
        assert table.column(COPY_ID_COLUMN).to_pylist() == ["copy-a", "copy-b"]
        assert table.schema.field(SOURCE_ID_COLUMN).type == pa.string()
        assert table.schema.field(COPY_ID_COLUMN).type == pa.string()
        assert table.schema.field("team_id").type == pa.int64()
        assert table.schema.field("properties").type == pa.string()
        assert orjson.loads(table.column("properties")[0].as_py()) == {"plan": "pro", "nested": {"x": 1}}
        assert table.schema.field("score").type == pa.int64()
        assert table.column("score").to_pylist() == [3, 4]

    def test_rejections_are_aligned_and_accepted_rows_keep_order(self):
        messages = [
            _message(source_id="keep-1", copy_id="c1"),
            b"not json",
            orjson.dumps(["not", "a", "dict"]),
            _message(source_id="", copy_id="c2"),
            _message(source_id=42, copy_id="c3"),
            _message(source_id="keep-2", copy_id=""),
            _message(source_id="keep-2", copy_id=17),
            _message(source_id="keep-2", copy_id="c4", team_id=None),
            _message(source_id="keep-2", copy_id="c4", team_id="7"),
            _message(source_id="keep-2", copy_id="c4", team_id=True),
            _message(source_id="keep-2", copy_id="c4", team_id=0),
            _message(source_id="keep-2", copy_id="c4", team_id=-3),
            _message(source_id="keep-2", copy_id="c5", inserted_at="2026-03-01 00:00:00"),
            _message(source_id="keep-2", copy_id="c6", _source_inserted_at_version=1),
            _message(source_id="keep-2", copy_id="c7", _inserted_at="2026-03-01 00:00:00"),
            _message(source_id="keep-2", copy_id="c8"),
        ]

        result = staged.convert(messages)

        assert result.rejections == (
            None,
            staged.REASON_JSON_PARSE,
            staged.REASON_JSON_PARSE,
            staged.REASON_INVALID_SOURCE_ID,
            staged.REASON_INVALID_SOURCE_ID,
            staged.REASON_INVALID_COPY_ID,
            staged.REASON_INVALID_COPY_ID,
            staged.REASON_MISSING_TEAM_ID,
            staged.REASON_INVALID_TEAM_ID,
            staged.REASON_INVALID_TEAM_ID,
            staged.REASON_INVALID_TEAM_ID,
            staged.REASON_INVALID_TEAM_ID,
            staged.REASON_RESERVED_COLUMN,
            staged.REASON_RESERVED_COLUMN,
            staged.REASON_RESERVED_COLUMN,
            None,
        )
        assert result.rejection_counts() == {
            "json_parse": 2,
            "invalid_source_id": 2,
            "invalid_copy_id": 2,
            "missing_team_id": 1,
            "invalid_team_id": 4,
            "reserved_column": 3,
        }
        table = result.table
        assert table is not None
        assert table.num_rows == 2
        assert table.column(SOURCE_ID_COLUMN).to_pylist() == ["keep-1", "keep-2"]
        assert table.column(COPY_ID_COLUMN).to_pylist() == ["c1", "c8"]

    def test_identifiers_over_utf8_byte_limit_are_rejected(self):
        result = staged.convert(
            [
                _message(source_id="é" * 257, copy_id="c1"),
                _message(source_id="s2", copy_id="é" * 257),
                _message(source_id="é" * 256, copy_id="é" * 256),
            ]
        )

        assert result.rejections == (
            staged.REASON_INVALID_SOURCE_ID,
            staged.REASON_INVALID_COPY_ID,
            None,
        )
        assert result.table is not None
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["é" * 256]

    def test_identifiers_with_nul_are_rejected(self):
        result = staged.convert(
            [
                _message(source_id="s1\x00", copy_id="c1"),
                _message(source_id="s2", copy_id="c2\x00"),
                _message(source_id="ok", copy_id="c3"),
            ]
        )

        assert result.rejections == (
            staged.REASON_INVALID_SOURCE_ID,
            staged.REASON_INVALID_COPY_ID,
            None,
        )
        assert result.table is not None
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["ok"]
        with pytest.raises(ValueError, match="target_generation"):
            receipt_keys(None, target_generation="gen\x00")

    def test_case_folded_reserved_columns_are_rejected(self):
        messages = [
            _message(Inserted_At="x"),
            _message(_INSERTED_AT="x"),
            _message(_Source_Inserted_At_Version=1),
            _message(source_id="ok", copy_id="c"),
        ]

        result = staged.convert(messages)

        assert result.rejections == (staged.REASON_RESERVED_COLUMN,) * 3 + (None,)
        assert result.table is not None
        assert result.table.num_rows == 1

    def test_noncanonical_identity_column_aliases_are_rejected(self):
        messages = [
            _message(SOURCE_ID="alias"),
            _message(Source_ID="alias"),
            _message(COPY_ID="alias"),
            _message(Copy_Id="alias"),
            _message(TEAM_ID=7),
            _message(Team_Id=7),
            orjson.dumps({"SOURCE_ID": "only", "team_id": 7}),
            _message(source_id="ok", copy_id="c", team_id=7),
        ]

        result = staged.convert(messages)

        assert result.rejections == (staged.REASON_RESERVED_COLUMN,) * 7 + (None,)
        assert result.table is not None
        assert result.table.num_rows == 1
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["ok"]

    def test_duplicate_top_level_json_keys_are_rejected(self):
        messages = [
            b'{"uuid":"a","event":"e","team_id":7,"source_id":"first","source_id":"second","copy_id":"c1"}',
            b'{"uuid":"b","event":"e","team_id":7,"source_id":"s2","copy_id":"c2","copy_id":"c3"}',
            b'{"uuid":"c","event":"e","team_id":7,"source_id":"s3","copy_id":"c3","team_id":8}',
            _message(source_id="ok", copy_id="c4"),
        ]

        result = staged.convert(messages)

        assert result.rejections == (staged.REASON_DUPLICATE_JSON_KEY,) * 3 + (None,)
        assert result.table is not None
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["ok"]

    def test_malformed_json_variants_do_not_abort_valid_records(self):
        messages = [
            b'{"team_id":7,"source_id":"\\ud800","copy_id":"c"}',
            b'{"team_id":7,"source_id":"s","copy_id":"c","x":' + b"[" * 1200 + b"0" + b"]" * 1200 + b"}",
            b'{"team_id":7,"source_id":"s","copy_id":"c","n":' + b"1" * 5000 + b"}",
            _message(source_id="ok", copy_id="c"),
        ]

        result = staged.convert(messages)

        assert result.rejections == (staged.REASON_JSON_PARSE,) * 3 + (None,)
        assert result.table is not None
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["ok"]

    def test_nested_duplicate_json_keys_are_rejected(self):
        messages = [
            _message(source_id="s1", copy_id="c1", properties={"k": "v"}).replace(b'{"k":"v"}', b'{"k":"v","k":"w"}'),
            _message(source_id="s2", copy_id="c2", properties={"k": 1}).replace(b'{"k":1}', b'{"k":1,"\\u006b":2}'),
            _message(source_id="ok", copy_id="c3"),
        ]

        result = staged.convert(messages)

        assert result.rejections == (staged.REASON_DUPLICATE_JSON_KEY,) * 2 + (None,)
        assert result.table is not None
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["ok"]

    def test_nested_payload_canonicalization_does_not_rescan_child_spans(self):
        result = staged.convert(
            [
                _nested_message(
                    80,
                    source_id="s1",
                    copy_id="c1",
                    properties="x" * 4096,
                )
            ]
        )

        assert result.rejections == (None,)
        assert result.table is not None

    def test_uuid_rounding_in_float_column_is_rejected_before_publication(self):
        messages = [
            _message(uuid=1.5, source_id="s1", copy_id="c1"),
            _message(uuid=9007199254740993, source_id="s2", copy_id="c2"),
        ]

        result = staged.convert(messages)

        assert result.rejections == (None, staged.REASON_UNSUPPORTED_PAYLOAD)
        assert result.table is not None
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["s1"]
        assert result.table.column("uuid").to_pylist() == [1.5]
        assert result.table.column(staged.REJECTIONS_COLUMN).to_pylist() == ["unsupported_payload=1"]
        inner = _FakeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        with pytest.raises(staged.StagingConversionHeld, match="unsupported_payload=1"):
            sink.write(result)
        assert inner.writes == []

    def test_cumulative_json_allocation_budget_rejects_multiple_valid_messages(self, monkeypatch):
        monkeypatch.setattr(staged, "MAX_STAGED_JSON_ALLOCATIONS", 200)
        messages = [_message(properties=[{} for _ in range(60)]) for _ in range(3)]

        result = staged.convert(messages)

        assert result.rejections == (None, None, staged.REASON_UNSUPPORTED_PAYLOAD)
        assert result.table is not None
        assert result.table.num_rows == 2

    def test_cumulative_decoded_byte_budget_rejects_multiple_valid_messages(self, monkeypatch):
        monkeypatch.setattr(staged, "MAX_STAGED_DECODED_BYTES", 600)
        messages = [_message(properties="x" * 150) for _ in range(3)]

        result = staged.convert(messages)

        assert result.rejections == (None, None, staged.REASON_UNSUPPORTED_PAYLOAD)
        assert result.table is not None
        assert result.table.num_rows == 2

    def test_decoded_byte_budget_is_checked_before_canonical_scan(self, monkeypatch):
        monkeypatch.setattr(staged, "MAX_STAGED_DECODED_BYTES", 600)
        messages = [_message(properties="x" * 150) for _ in range(3)]
        original_scan = staged._scan_raw_source_payload
        scanned = []

        def counting_scan(raw, *, capture_key=None):
            scanned.append(len(raw))
            return original_scan(raw, capture_key=capture_key)

        monkeypatch.setattr(staged, "_scan_raw_source_payload", counting_scan)

        result = staged.convert(messages)

        assert result.rejections == (None, None, staged.REASON_UNSUPPORTED_PAYLOAD)
        assert len(scanned) == 2

    def test_cumulative_conversion_memory_budget_accounts_for_unicode_strings(self, monkeypatch):
        monkeypatch.setattr(staged, "MAX_STAGED_CONVERSION_MEMORY_BYTES", 200_000)
        ascii_message = _message(properties={"blob": "a" * 30_000}, source_id="s1", copy_id="c1")
        unicode_message = _message(properties={"blob": "a" * 30_000 + "😀"}, source_id="s2", copy_id="c2")

        result = staged.convert([ascii_message, unicode_message])

        assert result.rejections == (None, staged.REASON_UNSUPPORTED_PAYLOAD)
        assert result.table is not None
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["s1"]

    def test_memory_budget_treats_literal_and_escaped_unicode_equally(self, monkeypatch):
        prefix = (
            b'{"uuid":"11111111-1111-1111-1111-111111111111","event":"e","team_id":7,'
            b'"source_id":"s","copy_id":"c","properties":{"blob":"'
        )
        literal = prefix + b"a" * 100_000 + "é".encode() + b'"}}'
        escaped = prefix + b"a" * 100_000 + b"\\u00e9" + b'"}}'
        monkeypatch.setattr(staged, "MAX_STAGED_CONVERSION_MEMORY_BYTES", 350_000)

        for message in (literal, escaped):
            accepted = staged.convert([message])
            assert accepted.rejections == (None,)
            assert accepted.table is not None
            assert accepted.table.num_rows == 1

        monkeypatch.setattr(staged, "MAX_STAGED_CONVERSION_MEMORY_BYTES", 200_000)
        for message in (literal, escaped):
            rejected = staged.convert([message])
            assert rejected.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,)

    def test_raw_numeric_uuid_rounding_is_rejected_before_publication(self):
        result = staged.convert([b'{"uuid":9007199254740995.0,"team_id":7,"source_id":"s1","copy_id":"c1"}'])

        assert result.table is None
        assert result.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,)

    def test_raw_numeric_uuid_zero_requires_exact_zero_and_preserves_sign(self):
        assert staged._uuid_matches_raw(b"0", 0, 0) is True
        assert staged._uuid_matches_raw(b"0", 0, 42) is False
        assert staged._uuid_matches_raw(b"0", 0, 42.0) is False
        assert staged._uuid_matches_raw(b"0", 0, 0.0) is True
        assert staged._uuid_matches_raw(b"-0.0", 0.0, -0.0) is True
        assert staged._uuid_matches_raw(b"0.0", 0.0, -0.0) is False
        assert staged._uuid_matches_raw(b"-0.0", 0.0, 0.0) is False
        assert staged._uuid_matches_raw(b"-0", 0, 0) is False

    def test_zero_uuid_through_conversion_is_preserved(self):
        result = staged.convert(
            [
                b'{"uuid":0,"team_id":7,"source_id":"s1","copy_id":"c1"}',
                b'{"uuid":42,"team_id":7,"source_id":"s2","copy_id":"c2"}',
            ]
        )

        assert result.rejections == (None, None)
        assert result.table is not None
        assert result.table.column("uuid").to_pylist() == [0, 42]

    def test_canonical_payload_distinguishes_signed_zero(self):
        positive = staged._canonical_raw_source_payload(
            b'{"team_id":7,"source_id":"s1","copy_id":"c1","properties":0.0}'
        )
        negative = staged._canonical_raw_source_payload(
            b'{"team_id":7,"source_id":"s1","copy_id":"c1","properties":-0.0}'
        )

        assert positive != negative

    def test_signed_zero_duplicate_copies_block_as_conflicting(self):
        conversion = staged.convert(
            [
                b'{"uuid":"a","team_id":7,"source_id":"s1","copy_id":"c1","properties":0.0}',
                b'{"uuid":"a","team_id":7,"source_id":"s1","copy_id":"c1","properties":-0.0}',
            ]
        )
        assert conversion.table is not None
        receipt = _receipt(source_id="s1", copy_id="c1")

        result = join_receipts(conversion.table, [receipt], target_generation="events-v1")

        assert result.ready is None
        assert result.reasons == (staged.REASON_CONFLICTING_DUPLICATES,) * 2

    def test_nested_payload_canonicalization_scans_each_string_once(self, monkeypatch):
        original = arrow_converter._skip_json_string
        calls = 0

        def counting(raw, index):
            nonlocal calls
            calls += 1
            return original(raw, index)

        monkeypatch.setattr(arrow_converter, "_skip_json_string", counting)
        value = b"x" * (1024 * 1024)
        raw = (
            b'{"team_id":7,"source_id":"s1","copy_id":"c1","properties":'
            + b"[" * 160
            + b'"'
            + value
            + b'"'
            + b"]" * 160
            + b"}"
        )

        digest = staged._canonical_raw_source_payload(raw)

        assert len(digest) == 64
        assert calls <= 10

    def test_valid_records_match_normal_conversion(self):
        messages = [
            _message(uuid="a", source_id="s1", copy_id="c1", properties={"k": "v"}),
            _message(uuid="b", source_id="s2", copy_id="c2", extra=[1, 2]),
        ]

        staged_table = staged.convert(messages).table
        normal_table = arrow_converter.convert(messages)

        assert staged_table is not None
        assert normal_table is not None
        assert staged.SOURCE_PAYLOAD_COLUMN in staged_table.column_names
        assert staged_table.drop_columns([staged.SOURCE_PAYLOAD_COLUMN]).equals(normal_table)

    def test_no_accepted_rows_returns_none_table(self):
        result = staged.convert([b"bad", _message(source_id="")])

        assert result.table is None
        assert result.rejections == (staged.REASON_JSON_PARSE, staged.REASON_INVALID_SOURCE_ID)

    def test_deeply_nested_payload_boundary_converts_mixed_batch(self):
        messages = [
            _nested_message(160, source_id="deep", copy_id="c1"),
            _message(uuid="b", source_id="s2", copy_id="c2"),
        ]

        result = staged.convert(messages)

        assert result.rejections == (None, None)
        assert result.table is not None
        assert staged.REJECTIONS_METADATA_KEY not in (result.table.schema.metadata or {})
        assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["deep", "s2"]
        normal = arrow_converter.convert(messages)
        assert normal is not None and normal.num_rows == 2
        assert result.table.drop_columns([staged.SOURCE_PAYLOAD_COLUMN]).equals(normal)

    def test_wide_array_digest_memory_stays_bounded(self):
        import tracemalloc

        numbers = b",".join(str(index).encode("ascii") for index in range(100_000))
        raw = b'{"team_id":7,"properties":[' + numbers + b"]}"
        tracemalloc.start()
        try:
            digest = staged._canonical_raw_source_payload(raw)
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        assert len(digest) == 64
        assert peak_bytes < 100_000

    def test_wide_nested_object_is_rejected_before_json_materialization_and_bounded(self, monkeypatch):
        import tracemalloc

        from millpond import arrow_converter

        count = staged.MAX_CANONICAL_OBJECT_MEMBERS + 1_000
        keys = b",".join(b'"k%d":{}' % index for index in range(count))
        raw = b'{"uuid":"a","team_id":7,"source_id":"s1","copy_id":"c1","properties":{"nested":{' + keys + b"}}}"

        def fail_parse(_raw):
            raise AssertionError("wide object must be rejected before JSON materialization")

        monkeypatch.setattr(arrow_converter, "parse_message_raw", fail_parse)
        tracemalloc.start()
        try:
            result = staged.convert([raw])
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        assert result.table is None
        assert result.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,)
        assert peak_bytes < 64 * 1024 * 1024

    def test_nested_object_member_budget_is_aggregate(self, monkeypatch):
        monkeypatch.setattr(staged, "MAX_CANONICAL_OBJECT_MEMBERS", 3)
        monkeypatch.setattr(staged, "MAX_CANONICAL_TOTAL_OBJECT_MEMBERS", 5)
        raw = b'{"a":{"b":{"c":{}}},"d":{"e":{"f":{}}}}'

        with pytest.raises(ValueError, match="member limit"):
            staged._canonical_raw_source_payload(raw)

    def test_container_budget_counts_empty_objects_and_preserves_scalar_arrays(self, monkeypatch):
        monkeypatch.setattr(staged, "MAX_CANONICAL_CONTAINERS", 4)
        assert len(staged._canonical_raw_source_payload(b'{"a":[{},{}]}')) == 64
        with pytest.raises(ValueError, match="container limit"):
            staged._canonical_raw_source_payload(b'{"a":[{},{},{}]}')

        monkeypatch.setattr(staged, "MAX_CANONICAL_CONTAINERS", 2)
        raw = b'{"a":[' + b",".join(b"1" for _ in range(1000)) + b"]}"
        assert len(staged._canonical_raw_source_payload(raw)) == 64

    def test_large_payload_scan_failure_does_not_materialize_json(self, monkeypatch):
        from millpond import arrow_converter

        raw = (
            b'{"uuid":"\\ud800","team_id":7,"source_id":"s1","copy_id":"c1","properties":[' + b"{}," * 30_000 + b"{}]}"
        )
        assert len(raw) > staged.MAX_SCAN_FAILURE_PARSE_BYTES

        def fail_parse(_raw):
            raise AssertionError("large scan failure must not materialize JSON")

        monkeypatch.setattr(arrow_converter, "parse_message_raw", fail_parse)
        result = staged.convert([raw])

        assert result.table is None
        assert result.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,)

    def test_scalar_array_budget_is_cumulative_across_nested_arrays(self, monkeypatch):
        monkeypatch.setattr(staged, "MAX_CANONICAL_SCALAR_ELEMENTS", 4)
        assert len(staged._canonical_raw_source_payload(b'{"a":[[1,2],[3,4]]}')) == 64
        with pytest.raises(ValueError, match="scalar array element limit"):
            staged._canonical_raw_source_payload(b'{"a":[[1,2],[3,4,5]]}')

    def test_scalar_array_budget_rejects_through_convert_before_parse(self, monkeypatch):
        from millpond import arrow_converter

        monkeypatch.setattr(staged, "MAX_CANONICAL_SCALAR_ELEMENTS", 3)
        raw = b'{"uuid":"a","team_id":7,"source_id":"s1","copy_id":"c1","properties":["a","b","c","d"]}'

        def fail_parse(_raw):
            raise AssertionError("over-budget scalar array must not materialize JSON")

        monkeypatch.setattr(arrow_converter, "parse_message_raw", fail_parse)
        result = staged.convert([raw])

        assert result.table is None
        assert result.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,)

    def test_numeric_token_limit_rejects_through_convert_before_parse(self, monkeypatch):
        from millpond import arrow_converter

        monkeypatch.setattr(staged, "MAX_CANONICAL_NUMBER_BYTES", 16)
        raw = b'{"uuid":"a","team_id":7,"source_id":"s1","copy_id":"c1","properties":{"n":' + b"1" * 17 + b"}}"
        with pytest.raises(ValueError, match="number token limit"):
            staged._canonical_raw_source_payload(raw)
        with pytest.raises(ValueError, match="number token limit"):
            staged._canonical_json_number(b"1" * 17)

        def fail_parse(_raw):
            raise AssertionError("over-limit number must not materialize JSON")

        monkeypatch.setattr(arrow_converter, "parse_message_raw", fail_parse)
        result = staged.convert([raw])

        assert result.table is None
        assert result.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,)

    def test_sparse_batch_projection_is_bounded_before_arrow_conversion(self):
        messages = []
        for row in range(100):
            record = {f"field_{row}_{column}": column for column in range(250)}
            record.update(uuid=f"u{row}", team_id=7, source_id="s1", copy_id=f"c{row}")
            messages.append(orjson.dumps(record))

        result = staged.convert(messages)

        assert result.table is None
        assert result.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,) * len(messages)

    def test_payload_beyond_conversion_limits_is_rejected_per_message(self):
        deep = _nested_message(300, source_id="deep", copy_id="c1")
        valid = _message(uuid="b", source_id="s2", copy_id="c2")
        with pytest.raises(Exception):
            arrow_converter.convert([deep])

        for messages, expected_rejections in (
            ([deep, valid], (staged.REASON_UNSUPPORTED_PAYLOAD, None)),
            ([valid, deep], (None, staged.REASON_UNSUPPORTED_PAYLOAD)),
        ):
            result = staged.convert(messages)

            assert result.rejections == expected_rejections
            assert result.table is not None
            assert result.table.column(SOURCE_ID_COLUMN).to_pylist() == ["s2"]
            assert staged.SOURCE_PAYLOAD_COLUMN in result.table.column_names
            assert result.table.column(staged.REJECTIONS_COLUMN).to_pylist() == ["unsupported_payload=1"]
            metadata = result.table.schema.metadata or {}
            assert metadata[staged.REJECTIONS_METADATA_KEY] == b'{"unsupported_payload":1}'

        all_bad = staged.convert([deep])
        assert all_bad.table is None
        assert all_bad.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,)

    def test_mixed_integer_and_boolean_batch_failure_holds_without_raising(self):
        for records in (
            ({"event": 1}, {"event": True}),
            ({"a": 1, "b": True}, {"a": True, "b": 1}),
            ({"a": True, "b": 1}, {"a": 1, "b": True}),
        ):
            messages = [
                _message(source_id=f"s{index}", copy_id=f"c{index}", **record)
                for index, record in enumerate(records, start=1)
            ]
            result = staged.convert(messages)

            assert result.table is None
            assert result.rejections == (staged.REASON_UNSUPPORTED_PAYLOAD,) * 2
            inner = _FakeSink()
            sink = StagedSink(inner, receipt_lookup=lambda keys: ())
            with pytest.raises(staged.StagingConversionHeld, match="unsupported_payload=2"):
                sink.write(result)
            assert inner.writes == []

        reverse = staged.convert([_message(event=True), _message(event=1)])
        assert reverse.rejections == (None, None)
        assert reverse.table is not None
        assert reverse.table.column("event").to_pylist() == ["True", "1"]

    def test_conversion_buffer_keeps_fully_rejected_poll_for_table_consumers(self):
        inner = _FakeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        buffer = staged.StagedConversionBuffer()
        clean = staged.convert([_message(source_id="s1", copy_id="c1")])
        rejected = staged.convert([b"not json"])
        assert rejected.table is None

        buffer.add(clean)
        buffer.add(rejected)
        consolidated = buffer.consolidate()

        assert consolidated.table is not None
        assert consolidated.rejection_counts() == {staged.REASON_JSON_PARSE: 1}
        assert consolidated.table.column(staged.REJECTIONS_COLUMN).to_pylist() == ["json_parse=1"]
        assert (consolidated.table.schema.metadata or {})[staged.REJECTIONS_METADATA_KEY] == b'{"json_parse":1}'
        for candidate in (consolidated, consolidated.table):
            with pytest.raises(staged.StagingConversionHeld, match="json_parse=1"):
                sink.write(candidate)

        only_rejected = staged.StagedConversionBuffer()
        only_rejected.add(rejected)
        only = only_rejected.consolidate()
        assert only.table is None
        assert only.rejections == (staged.REASON_JSON_PARSE,)
        with pytest.raises(staged.StagingConversionHeld, match="json_parse=1"):
            sink.write(only)
        assert inner.writes == []

    def test_conversion_buffer_holds_combined_projection_over_budget(self):
        first = staged.convert(
            [
                orjson.dumps(
                    {"uuid": "a", "team_id": 7, "source_id": "s1", "copy_id": "c1", **{f"a{i}": i for i in range(6000)}}
                )
            ]
        )
        second = staged.convert(
            [
                orjson.dumps(
                    {"uuid": "b", "team_id": 7, "source_id": "s2", "copy_id": "c2", **{f"b{i}": i for i in range(6000)}}
                )
            ]
        )
        assert first.table is not None and second.table is not None
        buffer = staged.StagedConversionBuffer()
        buffer.add(first)
        buffer.add(second)
        consolidated = buffer.consolidate()
        assert consolidated.table is not None
        assert consolidated.rejection_counts() == {staged.REASON_INCOMPATIBLE_SCHEMA: 2}
        assert consolidated.table.column(staged.REJECTIONS_COLUMN).to_pylist() == ["incompatible_schema=2"] * 1

    def test_conversion_buffer_holds_incompatible_schema_across_polls(self):
        inner = _FakeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        buffer = staged.StagedConversionBuffer()
        buffer.add(staged.convert([_message(source_id="s1", copy_id="c1", extra=1)]))
        buffer.add(staged.convert([_message(source_id="s2", copy_id="c2", extra=True)]))

        consolidated = buffer.consolidate()

        assert consolidated.rejection_counts() == {staged.REASON_INCOMPATIBLE_SCHEMA: 2}
        assert consolidated.table is not None
        assert consolidated.table.column(staged.REJECTIONS_COLUMN).to_pylist() == ["incompatible_schema=2"]
        assert (consolidated.table.schema.metadata or {})[staged.REJECTIONS_METADATA_KEY] == (
            b'{"incompatible_schema":2}'
        )
        for candidate in (consolidated, consolidated.table):
            with pytest.raises(staged.StagingConversionHeld, match="incompatible_schema=2"):
                sink.write(candidate)
        assert inner.writes == []

    def test_conversion_buffer_holds_null_to_integer_schema_across_polls(self):
        inner = _FakeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        buffer = staged.StagedConversionBuffer()
        buffer.add(staged.convert([_message(source_id="s1", copy_id="c1", score=None)]))
        buffer.add(staged.convert([_message(source_id="s2", copy_id="c2", score=7)]))

        consolidated = buffer.consolidate()

        assert consolidated.rejection_counts() == {staged.REASON_INCOMPATIBLE_SCHEMA: 2}
        assert consolidated.table is not None
        assert consolidated.table.column(staged.REJECTIONS_COLUMN).to_pylist() == ["incompatible_schema=2"]
        for candidate in (consolidated, consolidated.table):
            with pytest.raises(staged.StagingConversionHeld, match="incompatible_schema=2"):
                sink.write(candidate)
        assert inner.writes == []

    def test_conversion_buffer_holds_recorded_rejections_with_incompatible_tables(self):
        inner = _FakeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        buffer = staged.StagedConversionBuffer()
        buffer.add(
            staged.convert(
                [
                    _message(source_id="s1", copy_id="c1"),
                    _nested_message(300, source_id="deep", copy_id="c2"),
                ]
            )
        )
        buffer.add(staged.convert([_message(source_id="s3", copy_id="c3", event=7)]))

        consolidated = buffer.consolidate()

        assert consolidated.rejection_counts() == {staged.REASON_UNSUPPORTED_PAYLOAD: 1}
        assert consolidated.table is not None
        with pytest.raises(staged.StagingConversionHeld, match="unsupported_payload=1"):
            sink.write(consolidated.table)
        assert inner.writes == []

    def test_empty_input(self):
        result = staged.convert([])

        assert result.table is None
        assert result.rejections == ()

    def test_identity_columns_cannot_be_json_text_columns(self):
        with pytest.raises(ValueError, match="identity columns"):
            staged.convert([_message()], json_text_columns={SOURCE_ID_COLUMN})

    def test_forwarding_retry_keeps_source_and_copy_identity(self):
        raw = _message(source_id="original-source", copy_id="original-copy")

        first = staged.convert([raw])
        second = staged.convert([raw])

        assert first.table is not None and second.table is not None
        assert first.table.column(SOURCE_ID_COLUMN).to_pylist() == ["original-source"]
        assert second.table.column(SOURCE_ID_COLUMN).to_pylist() == ["original-source"]
        assert first.table.column(COPY_ID_COLUMN).to_pylist() == ["original-copy"]
        assert second.table.column(COPY_ID_COLUMN).to_pylist() == ["original-copy"]


class TestReceiptJoin:
    def test_exact_clock_explicit_null_and_presence_marker(self):
        conversion = staged.convert(
            [
                _message(uuid="a", source_id="s1", copy_id="c1"),
                _message(uuid="b", source_id="s2", copy_id="c2"),
            ]
        )
        assert conversion.table is not None

        result = join_receipts(
            conversion.table,
            [
                _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A),
                _receipt(source_id="s2", copy_id="c2", inserted_at=None),
            ],
            target_generation="events-v1",
        )

        assert result.blocked is None
        assert result.reasons == ()
        ready = result.ready
        assert ready is not None
        assert ready.schema.field(INSERTED_AT_COLUMN).type == pa.timestamp("us", tz="UTC")
        assert ready.schema.field(SOURCE_INSERTED_AT_VERSION_COLUMN).type == pa.int16()
        assert not ready.schema.field(SOURCE_INSERTED_AT_VERSION_COLUMN).nullable
        assert INSERTED_AT_COLUMN not in conversion.table.column_names
        assert SOURCE_INSERTED_AT_VERSION_COLUMN not in conversion.table.column_names
        assert "_inserted_at" not in ready.column_names
        assert ready.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A, None]
        assert ready.column(INSERTED_AT_COLUMN).null_count == 1
        assert ready.column(SOURCE_INSERTED_AT_VERSION_COLUMN).to_pylist() == [1, 1]

    def test_clock_is_normalized_to_utc_without_losing_microseconds(self):
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None
        local = datetime(2026, 3, 1, 14, 0, 0, 123456, tzinfo=timezone(timedelta(hours=2)))

        result = join_receipts(
            conversion.table,
            [Receipt(7, "events-v1", "s1", "c1", local, 1)],
            target_generation="events-v1",
        )

        assert result.ready is not None
        assert result.ready.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A]

    def test_receipt_requires_explicit_presence_marker(self):
        with pytest.raises(TypeError):
            Receipt(7, "events-v1", "s1", "c1", CLOCK_A)

        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None
        result = join_receipts(
            conversion.table,
            [Receipt(7, "events-v1", "s1", "c1", CLOCK_A, None)],
            target_generation="events-v1",
        )
        assert result.ready is None
        assert result.reasons == (staged.REASON_MISSING_PRESENCE,)

    def test_out_of_order_and_identical_duplicate_receipts(self):
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1"),
                _message(source_id="s2", copy_id="c2"),
                _message(source_id="s3", copy_id="c3"),
            ]
        )
        assert conversion.table is not None
        receipts = [
            _receipt(source_id="s3", copy_id="c3", inserted_at=CLOCK_B),
            _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A),
            _receipt(source_id="s2", copy_id="c2", inserted_at=None),
            _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A),
        ]

        result = join_receipts(conversion.table, receipts, target_generation="events-v1")

        assert result.blocked is None
        assert result.ready is not None
        assert result.ready.column(SOURCE_ID_COLUMN).to_pylist() == ["s1", "s2", "s3"]
        assert result.ready.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A, None, CLOCK_B]
        assert result.ready.column(SOURCE_INSERTED_AT_VERSION_COLUMN).to_pylist() == [1, 1, 1]

    def test_blocked_rows_keep_source_digest_for_conflict_on_retry(self):
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1", event=1),
                _message(source_id="s1", copy_id="c1", event="1"),
            ]
        )
        assert conversion.table is not None
        missing = join_receipts(conversion.table, [], target_generation="events-v1")
        assert missing.ready is None
        assert missing.blocked is not None
        assert staged.SOURCE_PAYLOAD_COLUMN in missing.blocked.column_names

        retried = join_receipts(
            missing.blocked,
            [_receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)],
            target_generation="events-v1",
        )

        assert retried.ready is None
        assert retried.blocked is not None
        assert retried.reasons == (staged.REASON_CONFLICTING_DUPLICATES,) * 2

    def test_all_ready_join_reuses_input_columns(self):
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None

        result = join_receipts(
            conversion.table,
            [_receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)],
            target_generation="events-v1",
        )

        assert result.ready is not None
        assert staged.SOURCE_PAYLOAD_COLUMN not in result.ready.column_names
        assert (
            result.ready.column("uuid").chunk(0).buffers()[1].address
            == conversion.table.column("uuid").chunk(0).buffers()[1].address
        )

    def test_missing_evidence_blocks_and_explicit_null_is_valid(self):
        cases = {
            "no-receipt": [],
            "missing-marker": [_receipt(source_id="missing-marker", copy_id="c", **{VERSION_KEY: None})],
            "no-marker-key": [
                {
                    key: value
                    for key, value in _receipt(source_id="no-marker-key", copy_id="c").items()
                    if key != VERSION_KEY
                }
            ],
            "old-marker-key": [
                {
                    key: value
                    for key, value in _receipt(source_id="old-marker-key", copy_id="c").items()
                    if key != VERSION_KEY
                }
                | {"source_inserted_at_version": 1}
            ],
            "unsupported-version": [_receipt(source_id="unsupported-version", copy_id="c", **{VERSION_KEY: 2})],
            "missing-inserted-at": [
                {
                    key: value
                    for key, value in _receipt(source_id="missing-inserted-at", copy_id="c").items()
                    if key != "inserted_at"
                }
            ],
            "naive-clock": [
                _receipt(
                    source_id="naive-clock",
                    copy_id="c",
                    inserted_at=datetime(2026, 3, 1, 12, 0, 0, 123456),
                )
            ],
            "invalid-clock": [_receipt(source_id="invalid-clock", copy_id="c", inserted_at="2026-03-01T12:00:00Z")],
            "explicit-null": [_receipt(source_id="explicit-null", copy_id="c", inserted_at=None)],
        }
        messages = [_message(source_id=source_id, copy_id="c") for source_id in cases]
        conversion = staged.convert(messages)
        assert conversion.table is not None
        receipts = [receipt for values in cases.values() for receipt in values]

        result = join_receipts(conversion.table, receipts, target_generation="events-v1")

        assert result.ready is not None
        assert result.ready.column(SOURCE_ID_COLUMN).to_pylist() == ["explicit-null"]
        assert result.ready.column(INSERTED_AT_COLUMN).to_pylist() == [None]
        assert result.ready.column(SOURCE_INSERTED_AT_VERSION_COLUMN).to_pylist() == [1]
        assert result.blocked is not None
        assert result.blocked.column(SOURCE_ID_COLUMN).to_pylist() == [
            "no-receipt",
            "missing-marker",
            "no-marker-key",
            "old-marker-key",
            "unsupported-version",
            "missing-inserted-at",
            "naive-clock",
            "invalid-clock",
        ]
        assert result.reasons == (
            staged.REASON_MISSING_RECEIPT,
            staged.REASON_MISSING_PRESENCE,
            staged.REASON_MISSING_PRESENCE,
            staged.REASON_MISSING_PRESENCE,
            staged.REASON_UNSUPPORTED_PRESENCE_VERSION,
            staged.REASON_MISSING_INSERTED_AT,
            staged.REASON_INVALID_INSERTED_AT,
            staged.REASON_INVALID_INSERTED_AT,
        )

    def test_unrepresentable_utc_clock_is_invalid_evidence(self):
        overflow = datetime(1, 1, 1, 0, 0, 0, tzinfo=timezone(timedelta(hours=1)))
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None

        result = join_receipts(
            conversion.table,
            [_receipt(source_id="s1", copy_id="c1", inserted_at=overflow)],
            target_generation="events-v1",
        )

        assert result.ready is None
        assert result.blocked is not None
        assert result.reasons == (staged.REASON_INVALID_INSERTED_AT,)

    def test_duplicate_rows_and_receipts_resolve_evidence_once(self):
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1"),
                _message(source_id="s1", copy_id="c1"),
                _message(source_id="s1", copy_id="c1"),
            ]
        )
        assert conversion.table is not None
        receipts = [_receipt(source_id="s1", copy_id="c1"), _receipt(source_id="s1", copy_id="c1")]

        with patch.object(staged, "_resolve_evidence", wraps=staged._resolve_evidence) as resolve:
            result = join_receipts(conversion.table, receipts, target_generation="events-v1")

        assert resolve.call_count == 1
        assert result.ready is not None
        assert result.ready.num_rows == 1

    def test_conflicting_receipts_block(self):
        conversion = staged.convert(
            [
                _message(source_id="different-clocks", copy_id="c"),
                _message(source_id="null-vs-clock", copy_id="c"),
                _message(source_id="valid-vs-missing-marker", copy_id="c"),
            ]
        )
        assert conversion.table is not None
        receipts = [
            _receipt(source_id="different-clocks", copy_id="c", inserted_at=CLOCK_A),
            _receipt(source_id="different-clocks", copy_id="c", inserted_at=CLOCK_B),
            _receipt(source_id="null-vs-clock", copy_id="c", inserted_at=None),
            _receipt(source_id="null-vs-clock", copy_id="c", inserted_at=CLOCK_A),
            _receipt(source_id="valid-vs-missing-marker", copy_id="c", inserted_at=CLOCK_A),
            _receipt(source_id="valid-vs-missing-marker", copy_id="c", **{VERSION_KEY: None}),
        ]

        result = join_receipts(conversion.table, receipts, target_generation="events-v1")

        assert result.ready is None
        assert result.blocked is not None
        assert result.reasons == (staged.REASON_CONFLICTING_RECEIPTS,) * 3

    def test_duplicate_uuids_join_by_copy_identity_not_uuid(self):
        shared_uuid = "dddddddd-dddd-dddd-dddd-dddddddddddd"
        messages = [
            _message(uuid=shared_uuid, source_id="same-source", copy_id="early-copy"),
            _message(uuid=shared_uuid, source_id="same-source", copy_id="late-copy"),
            _message(uuid=shared_uuid, source_id="same-source", copy_id="missing-copy"),
        ]
        conversion = staged.convert(messages)
        assert conversion.table is not None
        receipts = [
            _receipt(source_id="same-source", copy_id="late-copy", inserted_at=CLOCK_B),
            _receipt(source_id="same-source", copy_id="early-copy", inserted_at=CLOCK_A),
        ]

        result = join_receipts(conversion.table, receipts, target_generation="events-v1")

        assert result.ready is not None
        assert result.ready.column("uuid").to_pylist() == [shared_uuid, shared_uuid]
        assert result.ready.column(COPY_ID_COLUMN).to_pylist() == ["early-copy", "late-copy"]
        assert result.ready.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A, CLOCK_B]
        assert result.blocked is not None
        assert result.blocked.column(COPY_ID_COLUMN).to_pylist() == ["missing-copy"]
        assert result.reasons == (staged.REASON_MISSING_RECEIPT,)

    def test_key_requires_matching_team_generation_source_and_copy(self):
        conversion = staged.convert(
            [
                _message(team_id=7, source_id="s1", copy_id="c1"),
                _message(team_id=8, source_id="s1", copy_id="c1"),
            ]
        )
        assert conversion.table is not None
        receipts = [
            _receipt(team_id=7, source_id="s1", copy_id="c1", inserted_at=CLOCK_A),
            _receipt(team_id=8, target_generation="events-v2", source_id="s1", copy_id="c1", inserted_at=CLOCK_B),
            _receipt(team_id=0, source_id="s1", copy_id="c1", inserted_at=CLOCK_B),
        ]

        result = join_receipts(conversion.table, receipts, target_generation="events-v1")

        assert result.ready is not None
        assert result.ready.column("team_id").to_pylist() == [7]
        assert result.ready.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A]
        assert result.blocked is not None
        assert result.blocked.column("team_id").to_pylist() == [8]
        assert result.reasons == (staged.REASON_MISSING_RECEIPT,)

    def test_string_team_id_receipt_matches_integer_row(self):
        conversion = staged.convert([_message(team_id=7, source_id="s1", copy_id="c1")])
        assert conversion.table is not None
        receipt = Receipt("7", "events-v1", "s1", "c1", CLOCK_A, 1)

        result = join_receipts(conversion.table, [receipt], target_generation="events-v1")

        assert result.ready is not None
        assert result.ready.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A]

    def test_receipt_key_rejects_nonpositive_and_invalid_team_ids(self):
        assert Receipt(7, "gen", "src", "copy", None, 1).key == ReceiptKey("7", "gen", "src", "copy")
        for team_id in (0, -1, True, "0", "-1", "07", "team"):
            with pytest.raises(ValueError):
                _ = Receipt(team_id, "gen", "src", "copy", None, 1).key
        with pytest.raises(ValueError):
            _ = Receipt(7, "gen", "", "copy", None, 1).key

    def test_duplicate_source_copy_rows_publish_once_or_block_when_different(self):
        conversion = staged.convert(
            [
                _message(uuid="same", source_id="dup-identical", copy_id="c1"),
                _message(uuid="same", source_id="dup-identical", copy_id="c1"),
                _message(uuid="one", source_id="dup-different", copy_id="c1"),
                _message(uuid="two", source_id="dup-different", copy_id="c1"),
            ]
        )
        assert conversion.table is not None
        receipts = [
            _receipt(source_id="dup-identical", copy_id="c1", inserted_at=CLOCK_A),
            _receipt(source_id="dup-different", copy_id="c1", inserted_at=CLOCK_B),
        ]

        result = join_receipts(conversion.table, receipts, target_generation="events-v1")

        assert result.ready is not None
        assert result.ready.column(SOURCE_ID_COLUMN).to_pylist() == ["dup-identical"]
        assert result.blocked is not None
        assert result.blocked.column(SOURCE_ID_COLUMN).to_pylist() == ["dup-different", "dup-different"]
        assert result.reasons == (staged.REASON_CONFLICTING_DUPLICATES,) * 2

    def test_join_rejects_case_folded_evidence_or_sink_columns(self):
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        for column in ("Inserted_At", "_SOURCE_INSERTED_AT_VERSION", "_INSERTED_AT"):
            table = conversion.table.append_column(column, pa.array(["x"]))
            with pytest.raises(ValueError, match="evidence or sink columns"):
                join_receipts(table, [], target_generation="events-v1")

    def test_join_rejects_noncanonical_identity_aliases_and_duplicate_columns(self):
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        for alias in ("SOURCE_ID", "Source_Id", "COPY_ID", "Copy_Id", "TEAM_ID", "Team_Id"):
            table = conversion.table.append_column(alias, pa.array(["alias"] * conversion.table.num_rows))
            with pytest.raises(ValueError, match="noncanonical identity"):
                join_receipts(table, [], target_generation="events-v1")
            with pytest.raises(ValueError, match="noncanonical identity"):
                receipt_keys(table, target_generation="events-v1")

        duplicate = pa.Table.from_arrays(
            [
                conversion.table.column("team_id"),
                conversion.table.column(SOURCE_ID_COLUMN),
                conversion.table.column(SOURCE_ID_COLUMN),
                conversion.table.column(COPY_ID_COLUMN),
            ],
            names=["team_id", SOURCE_ID_COLUMN, SOURCE_ID_COLUMN, COPY_ID_COLUMN],
        )
        with pytest.raises(ValueError, match="duplicate column names"):
            join_receipts(duplicate, [], target_generation="events-v1")

    def test_join_rejects_missing_identity_columns(self):
        table = pa.table({"team_id": [7]})
        with pytest.raises(ValueError, match="missing required column"):
            join_receipts(table, [], target_generation="events-v1")

    def test_join_rejects_empty_target_generation(self):
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        with pytest.raises(ValueError, match="target_generation"):
            join_receipts(conversion.table, [], target_generation="")

    def test_target_generation_must_fit_receipt_id_byte_limit_everywhere(self):
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        at_limit = "é" * 256
        over_limit = "é" * 257
        assert len(at_limit.encode("utf-8")) == 512
        assert len(over_limit.encode("utf-8")) == 514

        assert receipt_keys(None, target_generation=at_limit) == ()
        assert receipt_keys(conversion.table, target_generation=at_limit)[0].target_generation == at_limit
        assert join_receipts(None, [], target_generation=at_limit) == staged.ReceiptJoin(None, None, ())

        for call in (
            lambda: receipt_keys(conversion.table, target_generation=over_limit),
            lambda: join_receipts(conversion.table, [], target_generation=over_limit),
        ):
            with pytest.raises(ValueError, match="target_generation"):
                call()

    def test_destination_generation_must_fit_receipt_id_byte_limit(self):
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        over_limit = "é" * 257
        inner = _FakeSink(generation=over_limit)
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())

        with pytest.raises(staged.StagingGenerationHeld, match="valid table generation"):
            sink.write(conversion.table)

        assert inner.writes == []

    def test_join_handles_none_and_empty_table(self):
        assert join_receipts(None, [], target_generation="events-v1") == staged.ReceiptJoin(None, None, ())
        empty = pa.table(
            {
                "team_id": pa.array([], type=pa.int64()),
                SOURCE_ID_COLUMN: pa.array([], type=pa.string()),
                COPY_ID_COLUMN: pa.array([], type=pa.string()),
            }
        )
        assert join_receipts(empty, [], target_generation="events-v1") == staged.ReceiptJoin(None, None, ())

    def test_rows_with_invalid_identity_or_team_are_blocked(self):
        table = pa.table(
            {
                "team_id": [7, None, 0, 7],
                SOURCE_ID_COLUMN: ["s", "s", "s", ""],
                COPY_ID_COLUMN: ["c", "c", "c", "c"],
            }
        )

        result = join_receipts(
            table,
            [_receipt(team_id=7, source_id="s", copy_id="c", inserted_at=CLOCK_A)],
            target_generation="events-v1",
        )

        assert result.ready is not None
        assert result.ready.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A]
        assert result.blocked is not None
        assert result.reasons == (
            staged.REASON_INVALID_TEAM_ID,
            staged.REASON_INVALID_TEAM_ID,
            staged.REASON_INVALID_IDENTITY,
        )

    def test_receipt_keys_are_unique_and_skip_invalid_rows(self):
        conversion = staged.convert(
            [
                _message(team_id=7, source_id="s1", copy_id="c1"),
                _message(team_id=7, source_id="s1", copy_id="c1"),
                _message(team_id=7, source_id="s2", copy_id="c2"),
                _message(team_id=0, source_id="s3", copy_id="c3"),
            ]
        )
        assert conversion.table is not None

        assert receipt_keys(conversion.table, target_generation="events-v1") == (
            ReceiptKey("7", "events-v1", "s1", "c1"),
            ReceiptKey("7", "events-v1", "s2", "c2"),
        )


class TestStagedSink:
    def test_missing_evidence_holds_whole_flush_then_publishes_without_private_ids(self):
        inner = _FakeSink()
        store = {
            ReceiptKey("7", "events-v1", "s1", "c1"): _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A),
        }
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            return [store[key] for key in keys if key in store]

        sink = StagedSink(inner, receipt_lookup=lookup)
        conversion = staged.convert(
            [
                _message(uuid="a", source_id="s1", copy_id="c1"),
                _message(uuid="b", source_id="s2", copy_id="c2"),
            ]
        )
        assert conversion.table is not None

        with pytest.raises(StagingEvidenceHeld) as held:
            sink.write(conversion.table, kafka_offsets=(("events", 0, 0, 1),), trigger="size")

        assert isinstance(held.value, FlushHeld)
        assert held.value.hold_reason == "staging_evidence"
        assert "missing_receipt=1" in str(held.value)
        assert inner.writes == []

        store[ReceiptKey("7", "events-v1", "s2", "c2")] = _receipt(source_id="s2", copy_id="c2", inserted_at=None)
        written = sink.write(conversion.table, kafka_offsets=(("events", 0, 0, 1),), trigger="size")

        assert written == 2
        assert len(inner.writes) == 1
        published, kwargs = inner.writes[0]
        assert kwargs == {
            "kafka_offsets": (("events", 0, 0, 1),),
            "trigger": "size",
            "expected_table_uuid": "events-v1",
        }
        assert SOURCE_ID_COLUMN not in published.column_names
        assert COPY_ID_COLUMN not in published.column_names
        assert published.column(INSERTED_AT_COLUMN).to_pylist() == [CLOCK_A, None]
        assert published.column(SOURCE_INSERTED_AT_VERSION_COLUMN).to_pylist() == [1, 1]
        assert len(lookup_calls) == 2

    def test_staged_sink_deduplicates_identical_rows_before_publish(self):
        inner = _FakeSink()
        receipt = _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)
        sink = StagedSink(
            inner,
            receipt_lookup=lambda keys: [receipt],
        )
        conversion = staged.convert(
            [
                _message(uuid="same", source_id="s1", copy_id="c1"),
                _message(uuid="same", source_id="s1", copy_id="c1"),
            ]
        )
        assert conversion.table is not None

        assert sink.write(conversion.table) == 1
        published, _kwargs = inner.writes[0]
        assert published.num_rows == 1
        assert staged.SOURCE_PAYLOAD_COLUMN not in published.column_names

    def test_identical_duplicate_drops_map_dropped_rows_to_kept_row(self):
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1"),
                _message(source_id="s1", copy_id="c1"),
            ]
        )
        assert conversion.table is not None
        assert staged.identical_duplicate_drops(conversion.table, target_generation="events-v1") == {1: 0}

        conflicting = staged.convert(
            [
                _message(source_id="s1", copy_id="c1", event="a"),
                _message(source_id="s1", copy_id="c1", event="b"),
            ]
        )
        assert conflicting.table is not None
        assert staged.identical_duplicate_drops(conflicting.table, target_generation="events-v1") == {}

    def test_duplicate_classification_reads_payloads_only_for_duplicate_rows(self):
        class _Schema:
            def get_field_index(self, name):
                assert name == staged.SOURCE_PAYLOAD_COLUMN
                return 0

        class _Taken:
            def __init__(self, values):
                self._values = values

            def to_pylist(self):
                return list(self._values)

        class _Column:
            def __init__(self, values):
                self._values = values
                self.taken = []

            def to_pylist(self):
                raise AssertionError("whole payload column materialized")

            def take(self, indices):
                indices = list(indices)
                self.taken.append(indices)
                return _Taken([self._values[index] for index in indices])

        class _Table:
            schema = _Schema()

            def __init__(self):
                self.payload = _Column({1: "a", 2: "a", 3: "b", 4: "c"})

            def column(self, index):
                assert index == 0
                return self.payload

            def take(self, indices):
                raise AssertionError("fallback full-row take should not run for string payloads")

        table = _Table()
        drops, conflicts = staged._classify_duplicate_groups(
            table,
            {("same",): [1, 2], ("different",): [3, 4]},
        )
        assert table.payload.taken == [[1, 2], [3, 4]]
        assert drops == {2: 1}
        assert conflicts == [[3, 4]]

    def test_staged_sink_holds_copies_that_only_collide_after_conversion(self):
        inner = _FakeSink()
        receipt = _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)
        sink = StagedSink(
            inner,
            receipt_lookup=lambda keys: [receipt],
        )
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1", event=1),
                _message(source_id="s1", copy_id="c1", event="1"),
            ]
        )
        assert conversion.table is not None
        assert conversion.table.column("event").to_pylist() == ["1", "1"]

        with pytest.raises(StagingEvidenceHeld) as held:
            sink.write(conversion.table)

        assert "conflicting_duplicates=2" in str(held.value)
        assert inner.writes == []

    def test_exact_json_numbers_keep_conflicting_copies_distinct(self):
        template = (
            b'{"uuid":"11111111-1111-1111-1111-111111111111","event":"$pageview",'
            b'"team_id":7,"source_id":"source-1","copy_id":"copy-1",'
            b'"properties":{"n":%s}}'
        )
        conversion = staged.convert(
            [
                template % b"9007199254740992.0",
                template % b"9007199254740993.0",
            ]
        )

        assert conversion.rejections == (None, None)
        assert conversion.table is not None
        result = join_receipts(
            conversion.table,
            [_receipt(source_id="source-1", copy_id="copy-1", inserted_at=CLOCK_A)],
            target_generation="events-v1",
        )

        assert result.ready is None
        assert result.reasons == (staged.REASON_CONFLICTING_DUPLICATES,) * 2

    def test_reordered_nested_object_keys_collapse_as_identical_copy(self):
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1", properties={"a": 1, "b": 2}),
                _message(source_id="s1", copy_id="c1", properties={"b": 2, "a": 1}),
            ]
        )
        assert conversion.table is not None
        properties = conversion.table.column("properties").to_pylist()
        assert properties[0] != properties[1]

        result = join_receipts(
            conversion.table,
            [_receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)],
            target_generation="events-v1",
        )

        assert result.blocked is None
        assert result.ready is not None
        assert result.ready.num_rows == 1
        assert result.ready.column("properties").to_pylist() == [properties[0]]

    def test_distinct_nested_json_strings_remain_conflicting(self):
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1", properties='{"a":1,"b":2}'),
                _message(source_id="s1", copy_id="c1", properties='{"b":2,"a":1}'),
            ]
        )
        assert conversion.table is not None

        result = join_receipts(
            conversion.table,
            [_receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)],
            target_generation="events-v1",
        )

        assert result.ready is None
        assert result.blocked is not None
        assert result.reasons == (staged.REASON_CONFLICTING_DUPLICATES,) * 2

        mixed = staged.convert(
            [
                _message(source_id="s1", copy_id="c1", properties={"a": 1}),
                _message(source_id="s1", copy_id="c1", properties='{"a":1}'),
            ]
        )
        assert mixed.table is not None
        mixed_result = join_receipts(
            mixed.table,
            [_receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)],
            target_generation="events-v1",
        )
        assert mixed_result.ready is None
        assert mixed_result.reasons == (staged.REASON_CONFLICTING_DUPLICATES,) * 2

    def test_staged_sink_decodes_identity_columns_once_per_write(self, monkeypatch):
        original = staged._row_keys
        calls = []

        def counting(table, target_generation):
            calls.append(target_generation)
            return original(table, target_generation)

        monkeypatch.setattr(staged, "_row_keys", counting)
        inner = _FakeSink()
        receipt = _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)
        sink = StagedSink(inner, receipt_lookup=lambda keys: [receipt])
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None

        assert sink.write(conversion.table) == 1

        assert calls == ["events-v1"]
        assert len(inner.writes) == 1

    def test_staged_sink_holds_before_materializing_receipt_subsets(self):
        inner = _FakeSink()
        receipt = _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)
        sink = StagedSink(inner, receipt_lookup=lambda keys: [receipt])
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1"),
                _message(source_id="s2", copy_id="c2"),
            ]
        )
        assert conversion.table is not None

        with patch("millpond.staged._materialize_receipt_join", side_effect=AssertionError("copied")):
            with pytest.raises(StagingEvidenceHeld, match="missing_receipt=1"):
                sink.write(conversion.table)

        assert inner.writes == []

    def test_staged_sink_holds_mixed_conversion_before_inner_sink(self):
        inner = _FakeSink()
        receipt = _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)
        sink = StagedSink(inner, receipt_lookup=lambda keys: [receipt])
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1"),
                _nested_message(300, source_id="deep", copy_id="c2"),
            ]
        )
        assert conversion.table is not None
        assert staged.REJECTIONS_METADATA_KEY in conversion.table.schema.metadata
        assert staged.REJECTIONS_COLUMN in conversion.table.column_names

        for candidate in (conversion.table, conversion):
            with pytest.raises(staged.StagingConversionHeld) as held:
                sink.write(candidate, kafka_offsets=(("events", 0, 0, 1),), trigger="size")
            assert held.value.hold_reason == "staging_conversion"
            assert "unsupported_payload=1" in str(held.value)
        assert inner.writes == []

    def test_clean_then_mixed_consolidation_keeps_rejection_marker(self):
        inner = _FakeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        clean = staged.convert([_message(source_id="s1", copy_id="c1")])
        mixed = staged.convert(
            [
                _message(source_id="s2", copy_id="c2"),
                _nested_message(300, source_id="deep", copy_id="c3"),
            ]
        )
        assert clean.table is not None and mixed.table is not None
        consolidated = pa.concat_tables([clean.table, mixed.table], promote_options="default")
        assert staged.REJECTIONS_METADATA_KEY not in (consolidated.schema.metadata or {})
        assert consolidated.column(staged.REJECTIONS_COLUMN).to_pylist() == [None, "unsupported_payload=1"]

        with pytest.raises(staged.StagingConversionHeld) as held:
            sink.write(consolidated, kafka_offsets=(("events", 0, 0, 2),), trigger="size")

        assert "unsupported_payload=1" in str(held.value)
        wrapped = staged.StagedConversion(table=consolidated)
        with pytest.raises(staged.StagingConversionHeld, match="unsupported_payload=1"):
            sink.write(wrapped, kafka_offsets=(("events", 0, 0, 2),), trigger="size")
        assert inner.writes == []

    def test_copies_colliding_after_conversion_hold_across_batches(self):
        inner = _FakeSink()
        receipt = _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)
        sink = StagedSink(
            inner,
            receipt_lookup=lambda keys: [receipt],
        )
        first = staged.convert([_message(source_id="s1", copy_id="c1", event=1)], json_text_columns=("event",))
        second = staged.convert([_message(source_id="s1", copy_id="c1", event="1")], json_text_columns=("event",))
        assert first.table is not None and second.table is not None
        merged = pa.concat_tables([first.table, second.table], promote_options="default")
        assert merged.column("event").to_pylist() == ["1", "1"]

        with pytest.raises(StagingEvidenceHeld) as held:
            sink.write(merged)

        assert "conflicting_duplicates=2" in str(held.value)
        assert inner.writes == []

    def test_staged_sink_requires_sink_to_preserve_evidence_columns(self):
        with pytest.raises(TypeError, match="require_columns"):
            StagedSink(object(), receipt_lookup=lambda keys: ())

        inner = _FakeSink()
        StagedSink(inner, receipt_lookup=lambda keys: ())
        assert inner.required_columns == {
            "team_id": pa.int64(),
            INSERTED_AT_COLUMN: INSERTED_AT_TYPE,
            SOURCE_INSERTED_AT_VERSION_COLUMN: SOURCE_INSERTED_AT_VERSION_TYPE,
        }
        assert inner.required_when_present == {"uuid"}

    def test_staged_sink_binds_receipt_generation_to_destination_table_uuid(self):
        generation_a = "0e0b6c8e-0000-0000-0000-000000000001"
        generation_b = "0e0b6c8e-0000-0000-0000-000000000002"
        inner = _FakeSink(generation=generation_a)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            return [Receipt(7, generation_a, "s1", "c1", CLOCK_A, 1)]

        sink = StagedSink(inner, receipt_lookup=lookup)
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None

        assert sink.write(conversion.table) == 1
        assert lookup_calls[0][0].target_generation == generation_a
        prepared = inner.prepared_schemas[0]
        assert "inserted_at" in prepared.names
        assert "_source_inserted_at_version" in prepared.names
        assert SOURCE_ID_COLUMN not in prepared.names
        assert COPY_ID_COLUMN not in prepared.names
        assert staged.SOURCE_PAYLOAD_COLUMN not in prepared.names

        inner.generation = generation_b
        with pytest.raises(staged.StagingGenerationHeld) as held:
            sink.write(conversion.table)

        assert held.value.hold_reason == "staging_generation"
        assert len(lookup_calls) == 1
        assert len(inner.writes) == 1

    def test_staged_sink_retains_first_generation_across_receipt_probe_replacement(self):
        class _ReplacingSink(_FakeSink):
            def __init__(self):
                super().__init__("events-v1")
                self.receipt_checks = 0

            def live_staged_generation(self):
                return self.generation

            def staged_commit_key(self, table_uuid, kafka_offsets, identities, *, stream_identity=None):
                return f"staged-{table_uuid}"

            def reconcile_staged_receipt(self, commit_key, *, expected_table_uuid=None):
                self.receipt_checks += 1
                self.generation = "events-v2"
                return False

        inner = _ReplacingSink()
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            return [
                Receipt(int(key.team_id), key.target_generation, key.source_id, key.copy_id, CLOCK_A, 1) for key in keys
            ]

        sink = StagedSink(inner, receipt_lookup=lookup)
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        offsets = (("events", 0, 0, 0),)

        with pytest.raises(staged.StagingGenerationHeld):
            sink.write(conversion.table, kafka_offsets=offsets)

        assert inner.receipt_checks == 1
        assert lookup_calls == []
        assert inner.writes == []

        with pytest.raises(staged.StagingGenerationHeld):
            sink.write(conversion.table, kafka_offsets=offsets)

        assert inner.receipt_checks == 1
        assert lookup_calls == []
        assert inner.writes == []

    def test_staged_sink_replays_prepared_commit_before_receipt_lookup(self):
        class _ReplaySink(_FakeSink):
            def __init__(self):
                super().__init__()
                self.replayed = []

            def reconcile_prepared(self, offsets):
                self.replayed.append(offsets)
                return 3

        inner = _ReplaySink()
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            raise AssertionError("expired evidence must not block prepared replay")

        sink = StagedSink(inner, receipt_lookup=lookup)
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None
        offsets = (("events", 0, 0, 2),)

        assert sink.write(conversion.table, kafka_offsets=offsets) == 3

        assert inner.replayed == [offsets]
        assert lookup_calls == []
        assert inner.writes == []
        assert sink.last_write_was_replay() is True
        assert sink.last_write_was_pre_submit() is True
        assert sink.last_write_was_definitive_refusal() is False

    def test_staged_sink_binds_generation_when_durable_receipt_replay_succeeds(self):
        class _DurableReplaySink(_FakeSink):
            def __init__(self):
                super().__init__("events-v1")
                self.receipt_checks = 0

            def staged_commit_key(self, table_uuid, kafka_offsets, identities, *, stream_identity=None):
                return "staged-key"

            def live_staged_generation(self):
                return self.generation

            def reconcile_staged_receipt(self, commit_key, *, expected_table_uuid=None):
                self.receipt_checks += 1
                return True

        inner = _DurableReplaySink()
        lookup_calls = []
        sink = StagedSink(inner, receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or ())
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        offsets = (("events", 0, 0, 0),)

        assert sink.write(conversion.table, kafka_offsets=offsets) == 0
        assert inner.receipt_checks == 1
        assert lookup_calls == []

        inner.generation = "events-v2"
        with pytest.raises(staged.StagingGenerationHeld):
            sink.write(conversion.table, kafka_offsets=offsets)
        assert lookup_calls == []
        assert inner.receipt_checks == 1

    def test_staged_sink_exposes_row_copy_ids_before_stripping_private_columns(self):
        inner = _FakeSink()

        def lookup(keys):
            return [
                Receipt(int(key.team_id), key.target_generation, key.source_id, key.copy_id, CLOCK_A, 1) for key in keys
            ]

        sink = StagedSink(inner, receipt_lookup=lookup)
        conversion = staged.convert(
            [
                _message(source_id="s1", copy_id="c1"),
                _message(source_id="s2", copy_id="c2"),
            ]
        )
        assert conversion.table is not None

        assert StagedSink.row_copy_ids(conversion) == ("c1", "c2")
        assert StagedSink.row_copy_ids(conversion.table) == ("c1", "c2")
        assert sink.write(conversion.table) == 2
        assert sink.last_write_copy_ids == ("c1", "c2")
        assert COPY_ID_COLUMN not in inner.writes[0][0].column_names

    def test_staged_sink_forwards_recovery_write_kwargs_and_delegates_flags(self):
        generation = "0e0b6c8e-0000-0000-0000-000000000001"
        inner = _FakeSink(generation=generation)
        inner.last_write_was_pre_submit = lambda: False
        inner.last_write_was_definitive_refusal = lambda: True
        inner.last_write_was_replay = lambda: True
        receipt = _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A, target_generation=generation)
        sink = StagedSink(inner, receipt_lookup=lambda keys: [receipt])
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None

        assert (
            sink.write(
                conversion.table,
                kafka_offsets=(("events", 0, 0, 0),),
                expected_table_uuid=generation,
                require_all_rows=True,
            )
            == 1
        )

        assert inner.writes[0][1]["expected_table_uuid"] == generation
        assert inner.writes[0][1]["require_all_rows"] is True
        assert sink.last_write_was_pre_submit() is False
        assert sink.last_write_was_definitive_refusal() is True
        assert sink.last_write_was_replay() is True

    def test_staged_sink_pre_submit_hold_does_not_inherit_stale_inner_flags(self):
        inner = _FakeSink()
        inner.last_write_was_pre_submit = lambda: False
        inner.last_write_was_definitive_refusal = lambda: True
        inner.last_write_was_replay = lambda: True
        receipts = [_receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A)]
        sink = StagedSink(inner, receipt_lookup=lambda keys: receipts)
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None

        assert sink.write(conversion.table) == 1
        assert sink.last_write_was_pre_submit() is False
        assert sink.last_write_was_definitive_refusal() is True
        assert sink.last_write_was_replay() is True

        receipts.clear()
        with pytest.raises(StagingEvidenceHeld):
            sink.write(conversion.table)

        assert sink.last_write_was_pre_submit() is True
        assert sink.last_write_was_definitive_refusal() is False
        assert sink.last_write_was_replay() is False

    def test_staged_sink_preserves_inner_outcome_when_prepared_replay_fails(self):
        class _ReplayFailSink(_FakeSink):
            def reconcile_prepared(self, offsets):
                self._pre_submit = False
                raise TimeoutError("lost commit response")

            def last_write_was_pre_submit(self):
                return self._pre_submit

            def last_write_was_definitive_refusal(self):
                return False

            def last_write_was_replay(self):
                return False

        inner = _ReplayFailSink()
        inner._pre_submit = True

        def lookup(keys):
            raise AssertionError("replay failure must not reach receipt lookup")

        sink = StagedSink(inner, receipt_lookup=lookup)
        conversion = staged.convert([_message()])
        assert conversion.table is not None

        with pytest.raises(TimeoutError):
            sink.write(conversion.table, kafka_offsets=(("events", 0, 4, 4),))

        assert sink.last_write_was_pre_submit() is False
        assert sink.last_write_was_definitive_refusal() is False
        assert sink.last_write_was_replay() is False

    def test_staged_sink_noop_reconciliation_then_hold_keeps_clean_flags(self):
        class _NoopReplaySink(_FakeSink):
            def reconcile_prepared(self, offsets):
                return None

            def last_write_was_pre_submit(self):
                return False

            def last_write_was_definitive_refusal(self):
                return True

            def last_write_was_replay(self):
                return True

        inner = _NoopReplaySink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        conversion = staged.convert([_message()])
        assert conversion.table is not None

        with pytest.raises(StagingEvidenceHeld):
            sink.write(conversion.table, kafka_offsets=(("events", 0, 4, 4),))

        assert sink.last_write_was_pre_submit() is True
        assert sink.last_write_was_definitive_refusal() is False
        assert sink.last_write_was_replay() is False
        assert inner.writes == []

    def test_staged_sink_prepare_scope_strips_private_columns(self):
        class _Scope:
            def __init__(self, generation):
                self.generation = generation

        class _ScopeSink(_FakeSink):
            def __init__(self):
                super().__init__()
                self.scope_schemas = []

            def prepare_scope(self, schema):
                self.scope_schemas.append(schema)
                return _Scope(self.generation)

        inner = _ScopeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())
        conversion = staged.convert([_message(source_id="s1", copy_id="c1")])
        assert conversion.table is not None

        scope = sink.prepare_scope(conversion.table.schema)

        assert scope.generation == inner.generation
        prepared = inner.scope_schemas[0]
        assert "inserted_at" in prepared.names
        assert "_source_inserted_at_version" in prepared.names
        assert SOURCE_ID_COLUMN not in prepared.names
        assert COPY_ID_COLUMN not in prepared.names
        assert staged.SOURCE_PAYLOAD_COLUMN not in prepared.names
        assert staged.REJECTIONS_COLUMN not in prepared.names

    def test_staged_sink_delegates_sink_protocol_and_hooks(self):
        inner = _FakeSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: ())

        sink.reset_caches()
        sink.close()

        assert inner.reset_count == 1
        assert inner.closed is True
        assert sink.is_retryable(RuntimeError("x")) is False
        assert sink.last_write_was_pre_submit() is True
        assert sink.last_write_was_definitive_refusal() is False
        assert sink.last_write_was_replay() is False
        assert sink.last_write_failure_confirmed_pre_send() is False
        assert sink.prepared_may_have_been_submitted() is False

    def test_staged_sink_prefers_inner_verified_snapshot_digest(self):
        class _Inner(_FakeSink):
            def last_verified_evidence_digest(self):
                return "verified-full-digest"

            def prepared_evidence_digest(self):
                return "prepared-digest"

        sink = StagedSink(_Inner(), receipt_lookup=lambda keys: ())
        sink._last_evidence_digest = "surviving-subset-digest"
        assert sink.last_evidence_digest() == "verified-full-digest"

    def test_staged_sink_delegates_confirmed_pre_send_outcome_after_inner_attempt(self):
        class _Inner(_FakeSink):
            def last_write_failure_confirmed_pre_send(self):
                return True

            def prepared_may_have_been_submitted(self):
                return False

        sink = StagedSink(_Inner(), receipt_lookup=lambda keys: ())
        assert sink.last_write_failure_confirmed_pre_send() is False
        assert sink.prepared_may_have_been_submitted() is False
        sink._inner_write_attempted = True
        assert sink.last_write_failure_confirmed_pre_send() is True
        assert sink.prepared_may_have_been_submitted() is False

    def test_preparation_only_sink_must_support_pinned_publication(self):
        prepared = []

        class _PrepOnlySink(_FakeSink):
            def prepare_staged_generation(self, schema):
                prepared.append(schema)
                return "events-v1"

            def write(self, batch):
                self.writes.append((batch, {}))
                return batch.num_rows

        inner = _PrepOnlySink()
        lookup_calls = []
        sink = StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or [_receipt()],
        )
        conversion = staged.convert([_message()])
        assert conversion.table is not None

        with pytest.raises(staged.StagingGenerationHeld, match="cannot pin publication"):
            sink.write(conversion.table)

        assert prepared == []
        assert lookup_calls == []
        assert inner.writes == []

    def test_explicit_pinned_key_reuses_live_generation_lookup(self):
        class _CountingSink(_FakeSink):
            def __init__(self):
                super().__init__("events-v1")
                self.live_calls = 0
                self.receipt_checks = 0

            def live_staged_generation(self):
                self.live_calls += 1
                return self.generation

            def staged_commit_key(self, table_uuid, kafka_offsets, identities, *, stream_identity=None):
                return f"staged-{table_uuid}"

            def reconcile_staged_receipt(self, commit_key, *, expected_table_uuid=None):
                self.receipt_checks += 1
                return False

        inner = _CountingSink()
        sink = StagedSink(
            inner,
            receipt_lookup=lambda keys: [
                Receipt(int(key.team_id), key.target_generation, key.source_id, key.copy_id, CLOCK_A, 1) for key in keys
            ],
        )
        conversion = staged.convert([_message()])
        assert conversion.table is not None

        assert (
            sink.write(
                conversion.table,
                expected_table_uuid="events-v1",
                commit_key="staged-events-v1",
                commit_plan=(("events", 0, 0, 7, "source-1", "copy-1"),),
                kafka_offsets=(("events", 0, 0, 0),),
            )
            == 1
        )
        assert inner.live_calls == 1
        assert inner.receipt_checks == 1
        assert inner.writes

    def test_preparation_only_sink_receives_expected_generation_pin(self):
        class _PrepSink(_FakeSink):
            def prepare_staged_generation(self, schema):
                return "events-v1"

        inner = _PrepSink()
        sink = StagedSink(inner, receipt_lookup=lambda keys: [_receipt()])
        conversion = staged.convert([_message()])
        assert conversion.table is not None

        assert sink.write(conversion.table) == 1

        assert inner.writes[0][1]["expected_table_uuid"] == "events-v1"

    def test_pinned_generation_hook_cannot_override_configured_generation(self):
        class _PinnedSink(_FakeSink):
            def prepare_pinned_generation(self, expected_table_uuid):
                return "events-v2"

            def staged_generation(self):
                return "events-v2"

        inner = _PinnedSink()
        lookup_calls = []
        sink = StagedSink(
            inner,
            target_generation="events-v1",
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or [_receipt()],
        )
        conversion = staged.convert([_message()])
        assert conversion.table is not None

        with pytest.raises(staged.StagingGenerationHeld):
            sink.write(conversion.table)

        assert lookup_calls == []
        assert inner.writes == []

    def test_preparation_hook_cannot_override_configured_generation(self):
        class _PrepSink(_FakeSink):
            def prepare_staged_generation(self, schema, *, expected_table_uuid=None):
                return "events-v2"

        inner = _PrepSink()
        lookup_calls = []
        sink = StagedSink(
            inner,
            target_generation="events-v1",
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or [_receipt()],
        )
        conversion = staged.convert([_message()])
        assert conversion.table is not None

        with pytest.raises(staged.StagingGenerationHeld):
            sink.write(conversion.table)

        assert lookup_calls == []
        assert inner.writes == []

    def test_staged_sink_checks_getter_only_generation_against_configured_and_bound_pins(self):
        class _GetterOnlySink(_FakeSink):
            def __init__(self, generation):
                super().__init__()
                self.generation = generation
                self.prepare_staged_generation = None

            def staged_generation(self):
                return self.generation

        inner = _GetterOnlySink("events-v2")
        lookup_calls = []
        sink = StagedSink(
            inner,
            target_generation="events-v1",
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or (),
        )
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        with pytest.raises(staged.StagingGenerationHeld):
            sink.write(conversion.table)
        assert lookup_calls == []
        assert inner.writes == []

        inner.generation = "events-v1"
        receipt = _receipt()
        bound_sink = StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or [receipt],
        )
        assert bound_sink.write(conversion.table) == 1
        assert lookup_calls
        inner.generation = "events-v2"
        lookup_calls.clear()
        with pytest.raises(staged.StagingGenerationHeld):
            bound_sink.write(conversion.table)
        assert lookup_calls == []
        assert len(inner.writes) == 1

    def test_staged_sink_holds_when_getter_generation_changes_during_receipt_lookup(self):
        class _GetterSink(_FakeSink):
            def __init__(self):
                super().__init__()
                self.generation = "events-v1"
                self.prepare_staged_generation = None

            def staged_generation(self):
                return self.generation

        inner = _GetterSink()

        def lookup(keys):
            inner.generation = "events-v2"
            return [_receipt()]

        sink = StagedSink(inner, target_generation="events-v1", receipt_lookup=lookup)
        conversion = staged.convert([_message()])
        assert conversion.table is not None
        with pytest.raises(staged.StagingGenerationHeld):
            sink.write(conversion.table)
        assert inner.writes == []

        inner.generation = "events-v1"

        def stable_lookup(keys):
            return [_receipt()]

        stable_sink = StagedSink(inner, target_generation="events-v1", receipt_lookup=stable_lookup)
        assert stable_sink.write(conversion.table) == 1
        assert inner.writes[0][1]["expected_table_uuid"] == "events-v1"


class TestStagedEvidenceDigest:
    def _plan(self, table, receipts):
        row_keys = staged._row_keys(table, "events-v1")
        return staged._plan_receipt_join(
            table,
            receipts,
            target_generation="events-v1",
            row_keys=row_keys,
        )

    def test_plan_digest_is_keyed_order_independent_and_detects_clock_swap(self):
        conversion = staged.convert(
            [
                _message(uuid="u1", source_id="s1", copy_id="c1"),
                _message(uuid="u2", source_id="s2", copy_id="c2"),
            ]
        )
        assert conversion.table is not None
        table = conversion.table
        receipts = [
            _receipt(source_id="s2", copy_id="c2", inserted_at=CLOCK_B),
            _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A),
        ]
        digest = staged.plan_evidence_digest(self._plan(table, receipts))
        reordered = table.take([1, 0])
        assert staged.plan_evidence_digest(self._plan(reordered, list(reversed(receipts)))) == digest
        swapped = [
            _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_B),
            _receipt(source_id="s2", copy_id="c2", inserted_at=CLOCK_A),
        ]
        assert staged.plan_evidence_digest(self._plan(table, swapped)) != digest
        explicit_null = [
            _receipt(source_id="s1", copy_id="c1", inserted_at=None),
            _receipt(source_id="s2", copy_id="c2", inserted_at=CLOCK_B),
        ]
        assert staged.plan_evidence_digest(self._plan(table, explicit_null)) != digest

    def test_manifest_stops_reading_entries_at_size_limit(self):
        def entries():
            for index in range(1000):
                if index >= 200:
                    raise AssertionError("manifest builder read past the size cap")
                yield (("7", "events-v1", f"s{index}", "c1"), 1, CLOCK_A)

        assert staged.staged_evidence_manifest(entries()) is None
        small = staged.staged_evidence_manifest(
            [
                (("7", "events-v1", "s1", "c1"), 1, CLOCK_A),
                (("7", "events-v1", "s2", "c2"), 1, None),
            ]
        )
        assert small is not None
        assert len(small.encode("utf-8")) <= staged.MAX_STAGED_EVIDENCE_MANIFEST_BYTES
        assert staged.staged_evidence_entries_match_manifest(
            [
                (("7", "events-v1", "s2", "c2"), 1, None),
                (("7", "events-v1", "s1", "c1"), 1, CLOCK_A),
            ],
            small,
        )

    def test_staged_sink_passes_canonical_digest_for_reordered_rows(self):
        class _EvidenceSink(_FakeSink):
            def __init__(self):
                super().__init__()
                self.digests = []

            def write(self, batch, *, expected_table_uuid=None, staged_evidence_digest=None, **kwargs):
                self.digests.append(staged_evidence_digest)
                return super().write(batch, expected_table_uuid=expected_table_uuid, **kwargs)

        conversion = staged.convert(
            [
                _message(uuid="u1", source_id="s1", copy_id="c1"),
                _message(uuid="u2", source_id="s2", copy_id="c2"),
            ]
        )
        assert conversion.table is not None
        receipts = [
            _receipt(source_id="s2", copy_id="c2", inserted_at=CLOCK_B),
            _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_A),
        ]
        inner = _EvidenceSink()
        sink = StagedSink(inner, target_generation="events-v1", receipt_lookup=lambda keys: receipts)
        assert sink.write(conversion.table) == 2
        reordered = conversion.table.take([1, 0])
        assert sink.write(reordered) == 2
        assert inner.digests[0] == inner.digests[1]
        assert inner.digests[0] is not None
        swapped = [
            _receipt(source_id="s1", copy_id="c1", inserted_at=CLOCK_B),
            _receipt(source_id="s2", copy_id="c2", inserted_at=CLOCK_A),
        ]
        swapped_sink = StagedSink(inner, target_generation="events-v1", receipt_lookup=lambda keys: swapped)
        assert swapped_sink.write(conversion.table) == 2
        assert inner.digests[2] != inner.digests[0]
