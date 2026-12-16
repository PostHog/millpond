"""Staged row conversion and receipt join for deletion coverage.

Staged rows preserve the source record's immutable opaque ``source_id`` and
``copy_id`` and only publish once a receipt establishes the source
``inserted_at``, including an explicit null. Receipts are keyed by
``(team_id, target_generation, source_id, copy_id)``; matching never uses event
UUIDs or the sink's flush-time ``_inserted_at``.

Payloads above the canonical scan budgets (object members, containers, scalar
array elements, numeric token length) or the projected Arrow batch budget are
rejected as ``unsupported_payload``. Any staged rejection holds the whole flush
under ``staging_conversion`` until the offending payload is removed or the
budget is changed.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import re
import sys
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

import orjson
import pyarrow as pa

from millpond import arrow_converter
from millpond.sink import FlushHeld

SOURCE_ID_COLUMN = "source_id"
COPY_ID_COLUMN = "copy_id"
TEAM_ID_COLUMN = "team_id"
EVENT_UUID_COLUMN = "uuid"
SOURCE_PAYLOAD_COLUMN = "_source_payload_digest"
REJECTIONS_COLUMN = "_staged_rejections"
REJECTIONS_METADATA_KEY = b"millpond.staged_rejections"
STAGED_TABLE_METADATA_KEY = b"millpond.staged_table"
STAGED_TABLE_METADATA_VALUE = b"v1"
MAX_CANONICAL_OBJECT_MEMBERS = 100_000
MAX_CANONICAL_TOTAL_OBJECT_MEMBERS = 500_000
MAX_CANONICAL_CONTAINERS = 100_000
MAX_CANONICAL_SCALAR_ELEMENTS = 100_000
MAX_CANONICAL_NUMBER_BYTES = 64 * 1024
MAX_SCAN_FAILURE_PARSE_BYTES = 64 * 1024
MAX_STAGED_PROJECTED_FIELDS = 10_000
MAX_STAGED_PROJECTED_CELLS = 2_000_000
MAX_STAGED_DECODED_BYTES = 64 * 1024 * 1024
MAX_STAGED_JSON_ALLOCATIONS = 1_000_000
MAX_STAGED_CONVERSION_MEMORY_BYTES = 224 * 1024 * 1024
INSERTED_AT_COLUMN = "inserted_at"
SOURCE_INSERTED_AT_VERSION_COLUMN = "_source_inserted_at_version"
SINK_INSERTED_AT_COLUMN = "_inserted_at"
SOURCE_INSERTED_AT_VERSION = 1

INSERTED_AT_TYPE = pa.timestamp("us", tz="UTC")
SOURCE_INSERTED_AT_VERSION_TYPE = pa.int16()

RESERVED_INPUT_COLUMNS = frozenset({INSERTED_AT_COLUMN, SOURCE_INSERTED_AT_VERSION_COLUMN, SINK_INSERTED_AT_COLUMN})
_RESERVED_FOLDED = frozenset(name.casefold() for name in RESERVED_INPUT_COLUMNS)
_INTERNAL_FOLDED = frozenset({SOURCE_PAYLOAD_COLUMN.casefold(), REJECTIONS_COLUMN.casefold()})
_PRIVATE_COLUMNS = (SOURCE_ID_COLUMN, COPY_ID_COLUMN, SOURCE_PAYLOAD_COLUMN, REJECTIONS_COLUMN)
_IDENTITY_COLUMNS = frozenset({SOURCE_ID_COLUMN, COPY_ID_COLUMN, TEAM_ID_COLUMN})
_IDENTITY_BY_FOLDED = {name.casefold(): name for name in _IDENTITY_COLUMNS}

REASON_JSON_PARSE = "json_parse"
REASON_DUPLICATE_JSON_KEY = "duplicate_json_key"
REASON_UNSUPPORTED_PAYLOAD = "unsupported_payload"
REASON_INVALID_SOURCE_ID = "invalid_source_id"
REASON_INVALID_COPY_ID = "invalid_copy_id"
REASON_MISSING_TEAM_ID = "missing_team_id"
REASON_INVALID_TEAM_ID = "invalid_team_id"
REASON_RESERVED_COLUMN = "reserved_column"
REASON_INCOMPATIBLE_SCHEMA = "incompatible_schema"

REASON_MISSING_RECEIPT = "missing_receipt"
REASON_MISSING_PRESENCE = "missing_presence"
REASON_MISSING_INSERTED_AT = "missing_inserted_at"
REASON_UNSUPPORTED_PRESENCE_VERSION = "unsupported_presence_version"
REASON_INVALID_INSERTED_AT = "invalid_inserted_at"
REASON_CONFLICTING_RECEIPTS = "conflicting_receipts"
REASON_INVALID_IDENTITY = "invalid_identity"
REASON_CONFLICTING_DUPLICATES = "conflicting_duplicates"

_INT64_MAX = 2**63 - 1
_TEAM_ID_RE = re.compile(r"^[1-9][0-9]*$")
_MISSING = object()


class _CanonicalPayloadLimitError(ValueError):
    """A raw payload exceeds the canonical scanner's object-member budget."""


MAX_RECEIPT_ID_BYTES = 512


def valid_receipt_id(value: object) -> bool:
    if not isinstance(value, str) or value == "" or "\x00" in value:
        return False
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return len(encoded) <= MAX_RECEIPT_ID_BYTES


def _validate_target_generation(value: object) -> str:
    if not valid_receipt_id(value):
        raise ValueError(
            f"target_generation must be a non-empty string of at most {MAX_RECEIPT_ID_BYTES} UTF-8 bytes without NUL"
        )
    return value


@dataclass(frozen=True)
class ReceiptKey:
    """Exact join key: canonical positive team ID plus opaque copy identifiers."""

    team_id: str
    target_generation: str
    source_id: str
    copy_id: str


@dataclass(frozen=True)
class Receipt:
    """Typed receipt boundary for one committed source copy.

    ``inserted_at`` is the exact UTC stored clock or ``None`` for an explicit
    source null. ``inserted_at_present`` distinguishes a wire record that
    omitted the field from one carrying an explicit null. The presence marker
    must be supplied explicitly and equal ``_source_inserted_at_version = 1``.
    """

    team_id: int | str
    target_generation: str
    source_id: str
    copy_id: str
    inserted_at: datetime | None
    source_inserted_at_version: int | None
    inserted_at_present: bool = True

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> Receipt:
        try:
            team_id = raw[TEAM_ID_COLUMN]
            target_generation = raw["target_generation"]
            source_id = raw[SOURCE_ID_COLUMN]
            copy_id = raw[COPY_ID_COLUMN]
        except KeyError:
            raise ValueError("receipt is missing a key field") from None
        return cls(
            team_id=team_id,
            target_generation=target_generation,
            source_id=source_id,
            copy_id=copy_id,
            inserted_at=raw.get(INSERTED_AT_COLUMN),
            source_inserted_at_version=raw.get(SOURCE_INSERTED_AT_VERSION_COLUMN),
            inserted_at_present=INSERTED_AT_COLUMN in raw,
        )

    @property
    def key(self) -> ReceiptKey:
        team_id = _team_key(self.team_id)
        if team_id is None:
            raise ValueError("invalid receipt team_id")
        for name in ("target_generation", "source_id", "copy_id"):
            value = getattr(self, name)
            if not valid_receipt_id(value):
                raise ValueError(f"invalid receipt {name}")
        return ReceiptKey(team_id, self.target_generation, self.source_id, self.copy_id)

    def evidence(self) -> _Evidence:
        version = self.source_inserted_at_version
        if version is None:
            return _Evidence(False, REASON_MISSING_PRESENCE)
        if type(version) is not int or version != SOURCE_INSERTED_AT_VERSION:
            return _Evidence(False, REASON_UNSUPPORTED_PRESENCE_VERSION)
        if not self.inserted_at_present:
            return _Evidence(False, REASON_MISSING_INSERTED_AT)
        ok, inserted_at = _normalize_inserted_at(self.inserted_at)
        if not ok:
            return _Evidence(False, REASON_INVALID_INSERTED_AT)
        return _Evidence(True, inserted_at=inserted_at)


@dataclass(frozen=True)
class StagedConversion:
    """Converted rows plus per-message rejection reasons aligned to the input."""

    table: pa.Table | None
    rejections: tuple[str | None, ...] = ()

    def rejection_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for reason in self.rejections:
            if reason is not None:
                counts[reason] = counts.get(reason, 0) + 1
        return counts


@dataclass(frozen=True)
class ReceiptJoin:
    """Publishable rows and held rows with reasons aligned to ``blocked``."""

    ready: pa.Table | None
    blocked: pa.Table | None
    reasons: tuple[str, ...] = ()


@dataclass(frozen=True)
class _Evidence:
    valid: bool
    reason: str | None = None
    inserted_at: datetime | None = None


def _team_key(value: object) -> str | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value) if 1 <= value <= _INT64_MAX else None
    if isinstance(value, str) and _TEAM_ID_RE.fullmatch(value) and int(value) <= _INT64_MAX:
        return value
    return None


def _normalize_inserted_at(value: object) -> tuple[bool, datetime | None]:
    if value is None:
        return True, None
    if not isinstance(value, datetime):
        return False, None
    try:
        if value.tzinfo is None or value.utcoffset() is None:
            return False, None
        return True, value.astimezone(UTC)
    except (OverflowError, ValueError):
        return False, None


_JSON_WS = re.compile(rb"[ \t\r\n]*")
_JSON_VALUE_DELIMITER = re.compile(rb"[ \t\r\n,}\]]")


def _canonical_json_number(token: bytes) -> bytes:
    if len(token) > MAX_CANONICAL_NUMBER_BYTES:
        raise _CanonicalPayloadLimitError("JSON number token limit exceeded")
    try:
        number = Decimal(token.decode("ascii"))
        sign, digits, exponent = number.as_tuple()
    except Exception:
        return token
    if not isinstance(exponent, int):
        return token
    if all(digit == 0 for digit in digits):
        return b"-0" if sign else b"0"
    digits = list(digits)
    while len(digits) > 1 and digits[-1] == 0:
        digits.pop()
        exponent += 1
    prefix = "-" if sign else ""
    return f"{prefix}{''.join(str(digit) for digit in digits)}e{exponent}".encode("ascii")


def _scan_raw_source_payload(
    raw: bytes,
    *,
    capture_key: str | None = None,
    top_level_keys: list[str] | None = None,
) -> tuple[str, bytes | None, int, int, int]:
    """Hash raw JSON bytes once while optionally capturing one top-level value."""
    digest = hashlib.sha256()
    captured: bytes | None = None
    total_object_members = 0
    container_count = 0
    scalar_array_elements = 0

    def consume_container() -> None:
        nonlocal container_count
        if container_count >= MAX_CANONICAL_CONTAINERS:
            raise _CanonicalPayloadLimitError("JSON container limit exceeded")
        container_count += 1

    def skip_ws(index: int) -> int:
        return _JSON_WS.match(raw, index).end()

    def scan_into(index: int, target, *, top_level: bool = False) -> int:
        nonlocal scalar_array_elements
        index = skip_ws(index)
        if index >= len(raw):
            raise ValueError("missing JSON value")
        byte = raw[index]
        if byte == 0x22:
            end = arrow_converter._skip_json_string(raw, index)
            value = orjson.loads(raw[index:end])
            if not isinstance(value, str):
                raise TypeError("JSON string did not decode")
            encoded = value.encode("utf-8")
            target.update(b"s" + len(encoded).to_bytes(8, "big") + encoded)
            return end
        if byte == 0x7B:
            return scan_object(index, target, top_level=top_level)
        if byte == 0x5B:
            consume_container()
            target.update(b"l")
            index = skip_ws(index + 1)
            if index < len(raw) and raw[index] == 0x5D:
                target.update(b"e")
                return index + 1
            while True:
                element_index = skip_ws(index)
                if element_index >= len(raw):
                    raise ValueError("unterminated JSON array")
                if raw[element_index] not in (0x7B, 0x5B):
                    if scalar_array_elements >= MAX_CANONICAL_SCALAR_ELEMENTS:
                        raise _CanonicalPayloadLimitError("JSON scalar array element limit exceeded")
                    scalar_array_elements += 1
                index = scan_into(element_index, target)
                index = skip_ws(index)
                if index >= len(raw):
                    raise ValueError("unterminated JSON array")
                if raw[index] == 0x2C:
                    index = skip_ws(index + 1)
                    continue
                if raw[index] == 0x5D:
                    target.update(b"e")
                    return index + 1
                raise ValueError("expected JSON array separator")
        if raw.startswith(b"true", index):
            target.update(b"b1")
            return index + 4
        if raw.startswith(b"false", index):
            target.update(b"b0")
            return index + 5
        if raw.startswith(b"null", index):
            target.update(b"n")
            return index + 4
        delimiter = _JSON_VALUE_DELIMITER.search(raw, index)
        end = delimiter.start() if delimiter is not None else len(raw)
        if end - index > MAX_CANONICAL_NUMBER_BYTES:
            raise _CanonicalPayloadLimitError("JSON number token limit exceeded")
        token = raw[index:end]
        if not token:
            raise ValueError("missing JSON value")
        tag = b"f" if any(marker in token for marker in (b".", b"e", b"E")) else b"i"
        canonical = _canonical_json_number(token)
        target.update(tag + len(canonical).to_bytes(8, "big") + canonical)
        return end

    def scan_object(index: int, target, *, top_level: bool = False) -> int:
        nonlocal captured, total_object_members
        consume_container()
        index = skip_ws(index + 1)
        entries: dict[str, bytes] = {}
        if index < len(raw) and raw[index] == 0x7D:
            target.update(b"d" + (0).to_bytes(8, "big"))
            return index + 1
        while True:
            index = skip_ws(index)
            if index >= len(raw) or raw[index] != 0x22:
                raise ValueError("expected JSON object key")
            key_end = arrow_converter._skip_json_string(raw, index)
            key = orjson.loads(raw[index:key_end])
            if not isinstance(key, str):
                raise TypeError("JSON object key is not a string")
            if top_level and top_level_keys is not None:
                top_level_keys.append(key)
            index = skip_ws(key_end)
            if index >= len(raw) or raw[index] != 0x3A:
                raise ValueError("expected JSON colon")
            if key in entries:
                raise arrow_converter.DuplicateJSONKeyError("duplicate nested JSON key")
            if (
                len(entries) >= MAX_CANONICAL_OBJECT_MEMBERS
                or total_object_members >= MAX_CANONICAL_TOTAL_OBJECT_MEMBERS
            ):
                raise _CanonicalPayloadLimitError("JSON object member limit exceeded")
            total_object_members += 1
            value_start = skip_ws(index + 1)
            child = hashlib.sha256()
            value_end = scan_into(value_start, child)
            if top_level and capture_key is not None and key == capture_key:
                captured = raw[value_start:value_end]
            entries[key] = child.digest()
            index = skip_ws(value_end)
            if index >= len(raw):
                raise ValueError("unterminated JSON object")
            if raw[index] == 0x2C:
                index += 1
                continue
            if raw[index] == 0x7D:
                break
            raise ValueError("expected JSON object separator")
        keys = sorted(entries)
        target.update(b"d" + len(keys).to_bytes(8, "big"))
        for key in keys:
            encoded = key.encode("utf-8")
            target.update(b"k" + len(encoded).to_bytes(8, "big") + encoded)
            target.update(entries[key])
        return index + 1

    scan_into(0, digest, top_level=True)
    return digest.hexdigest(), captured, container_count, total_object_members, scalar_array_elements


def _raw_payload_conversion_memory(raw: bytes) -> int:
    """Memory accounting for one decoded JSON payload, matching ``convert``.

    Uses the parsed string widths so equivalent literal and escaped JSON
    encodings receive the same budget decision.
    """
    try:
        parsed = orjson.loads(raw)
    except Exception:
        return 0
    if not isinstance(parsed, dict):
        return 0
    return _conversion_memory_bytes(parsed, len(raw))


def _raw_payload_conversion_limits(raw: bytes) -> tuple[int, frozenset[str]] | None:
    """Allocation count and top-level fields for chunk planning.

    Mirrors the scan ``convert`` performs for accepted messages. Returns
    ``None`` when the canonical scan rejects the payload, so callers do not
    parse JSON that conversion will reject without parsing.
    """
    keys: list[str] = []
    try:
        _, _, containers, object_members, scalar_elements = _scan_raw_source_payload(raw, top_level_keys=keys)
    except Exception:
        return None
    return containers + object_members + scalar_elements, frozenset(keys)


def _canonical_raw_source_payload(raw: bytes) -> str:
    """Hash raw JSON bytes while preserving exact numeric tokens.

    Object keys are sorted and strings are decoded so equivalent reordered
    payloads compare equal. Repeated object keys at any depth are rejected
    instead of collapsing to one ambiguous value. Numbers are canonicalized
    from their exact decimal token rather than the parsed binary64 value, so
    distinct large values that round to the same float remain distinguishable.
    Each subtree is scanned once: object members hash into fixed-size child
    digests, and arrays stream elements into the parent digest without
    materializing them.
    """
    return _scan_raw_source_payload(raw)[0]


def _validate_source_record(record: dict) -> str | None:
    for key in record:
        if not isinstance(key, str):
            continue
        folded = key.casefold()
        if folded in _RESERVED_FOLDED or folded in _INTERNAL_FOLDED:
            return REASON_RESERVED_COLUMN
        canonical = _IDENTITY_BY_FOLDED.get(folded)
        if canonical is not None and key != canonical:
            return REASON_RESERVED_COLUMN
    source_id = record.get(SOURCE_ID_COLUMN, _MISSING)
    if not valid_receipt_id(source_id):
        return REASON_INVALID_SOURCE_ID
    copy_id = record.get(COPY_ID_COLUMN, _MISSING)
    if not valid_receipt_id(copy_id):
        return REASON_INVALID_COPY_ID
    team_id = record.get(TEAM_ID_COLUMN, _MISSING)
    if team_id is _MISSING or team_id is None:
        return REASON_MISSING_TEAM_ID
    if type(team_id) is not int or not (1 <= team_id <= _INT64_MAX):
        return REASON_INVALID_TEAM_ID
    return None


def _uuid_value_preserved(original: object, converted: object) -> bool:
    """Whether Arrow conversion kept the source UUID value exact."""
    if original is None or converted is None:
        return original is None and converted is None
    if isinstance(original, bool) or isinstance(converted, bool):
        return type(original) is type(converted) and original == converted
    if isinstance(original, (int, float)) and isinstance(converted, (int, float)):
        return original == converted
    return type(original) is type(converted) and original == converted


def _uuid_matches_raw(raw_token: bytes | None, original: object, converted: object) -> bool:
    """Compare a converted UUID value with the exact raw JSON token when available."""
    if raw_token is None:
        return _uuid_value_preserved(original, converted)
    token = raw_token.strip()
    if token == b"null":
        return converted is None
    if token in (b"true", b"false"):
        expected = token == b"true"
        return type(converted) is bool and converted == expected
    if token.startswith(b'"'):
        try:
            expected_text = orjson.loads(token)
        except Exception:
            return False
        return type(converted) is str and converted == expected_text
    try:
        expected_number = Decimal(token.decode("ascii"))
    except Exception:
        return False
    if isinstance(converted, bool) or not isinstance(converted, (int, float)):
        return False
    if isinstance(converted, float):
        if not math.isfinite(converted):
            return False
        if expected_number == 0:
            return converted == 0 and expected_number.is_signed() == (math.copysign(1.0, converted) < 0)
        return Decimal.from_float(converted) == expected_number
    if expected_number == 0:
        return converted == 0 and not expected_number.is_signed()
    return Decimal(converted) == expected_number


def _filter_unpreserved_uuids(
    table: pa.Table | None,
    records: list[dict],
    payloads: list[str],
    accepted_indices: list[int],
    rejections: list[str | None],
    raw_uuid_tokens: list[bytes | None],
) -> tuple[pa.Table | None, list[str]]:
    if table is None:
        return None, []
    if EVENT_UUID_COLUMN not in table.column_names:
        return table, payloads
    converted = table.column(EVENT_UUID_COLUMN).to_pylist()
    keep: list[int] = []
    for row, (record, index, converted_value, raw_token) in enumerate(
        zip(records, accepted_indices, converted, raw_uuid_tokens, strict=True)
    ):
        if EVENT_UUID_COLUMN in record and not _uuid_matches_raw(raw_token, record[EVENT_UUID_COLUMN], converted_value):
            rejections[index] = REASON_UNSUPPORTED_PAYLOAD
            continue
        keep.append(row)
    if len(keep) == table.num_rows:
        return table, payloads
    if not keep:
        return None, []
    return table.take(pa.array(keep, type=pa.int64())), [payloads[i] for i in keep]


def _projected_conversion_exceeds_budget(records: list[dict]) -> bool:
    """Refuse a sparse batch whose dense Arrow projection would be too large."""
    if not records:
        return False
    max_fields = min(MAX_STAGED_PROJECTED_FIELDS, MAX_STAGED_PROJECTED_CELLS // len(records))
    fields: set[str] = set()
    for record in records:
        for key in record:
            fields.add(key)
            if len(fields) > max_fields:
                return True
    return False


def _convert_accepted_records(
    records: list[dict],
    payloads: list[str],
    accepted_indices: list[int],
    json_text_columns: Collection[str],
    rejections: list[str | None],
    raw_uuid_tokens: list[bytes | None],
) -> tuple[pa.Table | None, list[str]]:
    if _projected_conversion_exceeds_budget(records):
        for index in accepted_indices:
            rejections[index] = REASON_UNSUPPORTED_PAYLOAD
        return None, []
    try:
        table = arrow_converter.convert_records(records, json_text_columns=json_text_columns)
    except Exception:
        good_records: list[dict] = []
        good_payloads: list[str] = []
        good_indices: list[int] = []
        good_tokens: list[bytes | None] = []
        for record, payload, index, raw_token in zip(records, payloads, accepted_indices, raw_uuid_tokens, strict=True):
            try:
                arrow_converter.convert_records([record], json_text_columns=json_text_columns)
            except Exception:
                rejections[index] = REASON_UNSUPPORTED_PAYLOAD
                continue
            good_records.append(record)
            good_payloads.append(payload)
            good_indices.append(index)
            good_tokens.append(raw_token)
        if not good_records:
            return None, []
        if _projected_conversion_exceeds_budget(good_records):
            for index in good_indices:
                rejections[index] = REASON_UNSUPPORTED_PAYLOAD
            return None, []
        try:
            table = arrow_converter.convert_records(good_records, json_text_columns=json_text_columns)
        except Exception:
            for index in good_indices:
                rejections[index] = REASON_UNSUPPORTED_PAYLOAD
            return None, []
        return _filter_unpreserved_uuids(table, good_records, good_payloads, good_indices, rejections, good_tokens)
    return _filter_unpreserved_uuids(table, records, payloads, accepted_indices, rejections, raw_uuid_tokens)


def _rejection_summary(counts: Mapping[str, int]) -> str:
    return ", ".join(f"{reason}={count}" for reason, count in sorted(counts.items()))


def _attach_rejection_marker(table: pa.Table, counts: Mapping[str, int]) -> pa.Table:
    summary = _rejection_summary(counts)
    metadata = dict(table.schema.metadata or {})
    metadata[REJECTIONS_METADATA_KEY] = json.dumps(dict(sorted(counts.items())), separators=(",", ":")).encode()
    marker = pa.array([summary] * table.num_rows, type=pa.string())
    field = pa.field(REJECTIONS_COLUMN, pa.string(), nullable=False)
    if REJECTIONS_COLUMN in table.column_names:
        table = table.set_column(table.schema.get_field_index(REJECTIONS_COLUMN), field, marker)
    else:
        table = table.append_column(field, marker)
    return table.replace_schema_metadata(metadata)


def _mark_staged_table(table: pa.Table) -> pa.Table:
    metadata = dict(table.schema.metadata or {})
    metadata[STAGED_TABLE_METADATA_KEY] = STAGED_TABLE_METADATA_VALUE
    return table.replace_schema_metadata(metadata)


def is_staged_table(table: object) -> bool:
    """Whether ``table`` was produced by staged conversion, not just named alike."""
    if not isinstance(table, pa.Table):
        return False
    metadata = table.schema.metadata or {}
    return metadata.get(STAGED_TABLE_METADATA_KEY) == STAGED_TABLE_METADATA_VALUE


def staged_table_rejection_summary(table: pa.Table) -> str | None:
    """Rejection summary carried by a staged Arrow table, if any."""
    return _rejection_summary_from_table(table)


def _python_object_bytes(value: object) -> int:
    """Estimate the CPython heap held by one parsed JSON record.

    CPython stores a non-ASCII ``str`` as one, two, or four bytes per code
    point for the whole string, so a mostly-ASCII property carrying one emoji
    costs about four times its UTF-8 size. Counting the parsed objects plus
    the JSON strings ``_flatten_nested_to_json`` creates from them bounds the
    two large representations that exist together during conversion.
    """
    total = 0
    stack = [value]
    while stack:
        item = stack.pop()
        total += sys.getsizeof(item)
        if isinstance(item, dict):
            for key, nested in item.items():
                stack.append(key)
                stack.append(nested)
        elif isinstance(item, list):
            stack.extend(item)
    return total


def _json_string_shape(text: str) -> tuple[int, int]:
    r"""Return (characters, highest code point) of the JSON string for ``text``.

    This is an upper bound on the string ``orjson.dumps(...).decode()``
    produces: control characters are budgeted at the six-character ``\u``
    escape, and quotes/backslashes at two characters.
    """
    controls = 0
    for code in range(32):
        controls += text.count(chr(code))
    chars = 2 + len(text) + text.count('"') + text.count("\\") + 5 * controls
    if text.isascii():
        return chars, 127
    return chars, ord(max(text))


def _flattened_json_shape(value: object) -> tuple[int, int]:
    """Return the character count and highest code point of a nested JSON string."""
    chars = 0
    max_ord = 0
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            size, highest = _json_string_shape(item)
            chars += size
            if highest > max_ord:
                max_ord = highest
        elif isinstance(item, dict):
            count = len(item)
            chars += 2 + count + max(count - 1, 0)
            for key, nested in item.items():
                stack.append(key)
                stack.append(nested)
        elif isinstance(item, list):
            count = len(item)
            chars += 2 + max(count - 1, 0)
            stack.extend(item)
        elif item is True:
            chars += 4
        elif item is False:
            chars += 5
        elif item is None:
            chars += 4
        elif isinstance(item, int):
            chars += len(str(item))
        elif isinstance(item, float):
            chars += len(orjson.dumps(item))
        else:
            chars += len(orjson.dumps(item, default=str))
    return chars, max_ord


def _string_width(max_ord: int) -> int:
    if max_ord <= 0xFF:
        return 1
    if max_ord <= 0xFFFF:
        return 2
    return 4


def _conversion_memory_bytes(record: dict, raw_bytes: int) -> int:
    """Memory accounted for one accepted message before flattening.

    Includes the decoded JSON bytes, the parsed Python object graph, and the
    separate flattened JSON strings created while the parsed values live.
    """
    total = raw_bytes + _python_object_bytes(record)
    for value in record.values():
        if isinstance(value, (dict, list)):
            chars, max_ord = _flattened_json_shape(value)
            total += chars * _string_width(max_ord) + 64
    return total


def convert(messages: list[bytes], json_text_columns: Collection[str] = ()) -> StagedConversion:
    """Convert raw Kafka values into staged rows with immutable identities."""
    reserved_columns = set(json_text_columns) & _IDENTITY_COLUMNS
    if reserved_columns:
        raise ValueError(f"identity columns cannot be JSON-text columns: {sorted(reserved_columns)}")

    records: list[dict] = []
    payloads: list[str] = []
    accepted_indices: list[int] = []
    rejections: list[str | None] = []
    raw_uuid_tokens: list[bytes | None] = []
    decoded_bytes = 0
    json_allocations = 0
    conversion_memory_bytes = 0
    for raw in messages:
        raw_json = arrow_converter.decode_message_raw(raw)
        if raw_json is None:
            rejections.append(REASON_JSON_PARSE)
            continue
        if decoded_bytes + len(raw_json) > MAX_STAGED_DECODED_BYTES:
            rejections.append(REASON_UNSUPPORTED_PAYLOAD)
            continue
        scan_failed = False
        allocations = 0
        try:
            payload, raw_uuid_token, containers, object_members, scalar_elements = _scan_raw_source_payload(
                raw_json, capture_key=EVENT_UUID_COLUMN
            )
            allocations = containers + object_members + scalar_elements
        except arrow_converter.DuplicateJSONKeyError:
            rejections.append(REASON_DUPLICATE_JSON_KEY)
            continue
        except _CanonicalPayloadLimitError:
            rejections.append(REASON_UNSUPPORTED_PAYLOAD)
            continue
        except MemoryError:
            rejections.append(REASON_UNSUPPORTED_PAYLOAD)
            continue
        except Exception:
            if len(raw_json) > MAX_SCAN_FAILURE_PARSE_BYTES:
                rejections.append(REASON_UNSUPPORTED_PAYLOAD)
                continue
            scan_failed = True
            payload = ""
            raw_uuid_token = None
        if not scan_failed and json_allocations + allocations > MAX_STAGED_JSON_ALLOCATIONS:
            rejections.append(REASON_UNSUPPORTED_PAYLOAD)
            continue
        parsed = arrow_converter.parse_message_raw(raw_json)
        if parsed is None:
            rejections.append(REASON_JSON_PARSE)
            continue
        if scan_failed:
            rejections.append(REASON_UNSUPPORTED_PAYLOAD)
            continue
        reason = _validate_source_record(parsed)
        if reason is not None:
            rejections.append(reason)
            continue
        memory_bytes = _conversion_memory_bytes(parsed, len(raw_json))
        if conversion_memory_bytes + memory_bytes > MAX_STAGED_CONVERSION_MEMORY_BYTES:
            rejections.append(REASON_UNSUPPORTED_PAYLOAD)
            parsed = None
            continue
        decoded_bytes += len(raw_json)
        json_allocations += allocations
        conversion_memory_bytes += memory_bytes
        accepted_indices.append(len(rejections))
        records.append(parsed)
        payloads.append(payload)
        raw_uuid_tokens.append(raw_uuid_token)
        rejections.append(None)

    raw_json = b""
    parsed = None
    table, payloads = _convert_accepted_records(
        records, payloads, accepted_indices, json_text_columns, rejections, raw_uuid_tokens
    )
    if table is not None:
        table = table.append_column(
            pa.field(SOURCE_PAYLOAD_COLUMN, pa.string(), nullable=False),
            pa.array(payloads, type=pa.string()),
        )
        counts = Counter(reason for reason in rejections if reason is not None)
        if counts:
            table = _attach_rejection_marker(table, counts)
        table = _mark_staged_table(table)
    return StagedConversion(table=table, rejections=tuple(rejections))


class StagedConversionBuffer:
    """Accumulates conversion outcomes without losing zero-row rejections.

    Callers buffering multiple polls add every ``StagedConversion``, including
    outcomes whose ``table`` is ``None``. ``consolidate`` keeps the rejection
    state and marks any consolidated table so table-only consumers also hold.
    """

    def __init__(self) -> None:
        self._tables: list[pa.Table] = []
        self._rejections: list[str | None] = []
        self._schema_conflict = False
        self._incompatible_rows = 0

    def add(self, conversion: StagedConversion) -> None:
        if not isinstance(conversion, StagedConversion):
            raise TypeError("StagedConversionBuffer.add requires a StagedConversion")
        if conversion.table is not None:
            self._tables.append(conversion.table)
        self._rejections.extend(conversion.rejections)

    def clear(self) -> None:
        self._tables.clear()
        self._rejections.clear()
        self._schema_conflict = False
        self._incompatible_rows = 0

    def would_exceed_projection(self, table: pa.Table) -> bool:
        if not self._tables or self._schema_conflict or any(reason is not None for reason in self._rejections):
            return False
        union_names: set[str] = set(table.column_names)
        total_rows = table.num_rows
        for buffered in self._tables:
            union_names.update(buffered.column_names)
            total_rows += buffered.num_rows
        return (
            len(union_names) > MAX_STAGED_PROJECTED_FIELDS or total_rows * len(union_names) > MAX_STAGED_PROJECTED_CELLS
        )

    def consolidate(self) -> StagedConversion:
        recorded_rejections = any(reason is not None for reason in self._rejections)
        table = None
        if self._tables:
            if self._schema_conflict:
                self._incompatible_rows = sum(table.num_rows for table in self._tables)
                table = self._tables[0]
            elif recorded_rejections:
                table = self._tables[0]
            elif len(self._tables) == 1:
                table = self._tables[0]
            else:
                union_names: set[str] = set()
                for buffered in self._tables:
                    union_names.update(buffered.column_names)
                total_rows = sum(buffered.num_rows for buffered in self._tables)
                if (
                    len(union_names) > MAX_STAGED_PROJECTED_FIELDS
                    or total_rows * len(union_names) > MAX_STAGED_PROJECTED_CELLS
                ):
                    self._schema_conflict = True
                    self._incompatible_rows = total_rows
                    table = self._tables[0]
                else:
                    try:
                        table = pa.concat_tables(self._tables, promote_options="default")
                    except (pa.ArrowException, ValueError):
                        self._schema_conflict = True
                        self._incompatible_rows = total_rows
                        table = self._tables[0]
        rejections = self._effective_rejections()
        counts = Counter(reason for reason in rejections if reason is not None)
        if table is not None and counts:
            table = _attach_rejection_marker(table, counts)
        if table is not None:
            table = _mark_staged_table(table)
        return StagedConversion(table=table, rejections=rejections)

    def _effective_rejections(self) -> tuple[str | None, ...]:
        if not self._schema_conflict:
            return tuple(self._rejections)
        rejections = [reason if reason is not None else REASON_INCOMPATIBLE_SCHEMA for reason in self._rejections]
        incompatible = sum(1 for reason in rejections if reason == REASON_INCOMPATIBLE_SCHEMA)
        if incompatible < self._incompatible_rows:
            rejections.extend([REASON_INCOMPATIBLE_SCHEMA] * (self._incompatible_rows - incompatible))
        return tuple(rejections)


def _coerce_receipt(raw: Receipt | Mapping[str, object]) -> Receipt | None:
    if isinstance(raw, Receipt):
        return raw
    if isinstance(raw, Mapping):
        try:
            return Receipt.from_mapping(raw)
        except ValueError:
            return None
    return None


def _resolve_evidence(outcomes: list[_Evidence]) -> tuple[str | None, datetime | None]:
    valid = {outcome.inserted_at for outcome in outcomes if outcome.valid}
    invalid = {outcome.reason for outcome in outcomes if not outcome.valid}
    if invalid:
        if valid or len(invalid) > 1:
            return REASON_CONFLICTING_RECEIPTS, None
        return next(iter(invalid)), None
    if len(valid) > 1:
        return REASON_CONFLICTING_RECEIPTS, None
    return None, next(iter(valid))


def _validate_table(table: pa.Table) -> None:
    names = table.column_names
    if len(names) != len(set(names)):
        raise ValueError("staged table contains duplicate column names")
    for required in (TEAM_ID_COLUMN, SOURCE_ID_COLUMN, COPY_ID_COLUMN):
        if required not in names:
            raise ValueError(f"staged table is missing required column {required!r}")
    forbidden = [name for name in names if name.casefold() in _RESERVED_FOLDED]
    if forbidden:
        raise ValueError(f"staged table must not contain evidence or sink columns: {sorted(forbidden)}")
    aliases = [
        name
        for name in names
        if (canonical := _IDENTITY_BY_FOLDED.get(name.casefold())) is not None and name != canonical
    ]
    if aliases:
        raise ValueError(f"staged table must not contain noncanonical identity columns: {sorted(aliases)}")
    payload_index = table.schema.get_field_index(SOURCE_PAYLOAD_COLUMN)
    if payload_index >= 0:
        payload_type = table.schema.field(payload_index).type
        if not (pa.types.is_string(payload_type) or pa.types.is_large_string(payload_type)):
            raise ValueError("staged source payload comparison column must be a string")
    rejection_index = table.schema.get_field_index(REJECTIONS_COLUMN)
    if rejection_index >= 0:
        rejection_type = table.schema.field(rejection_index).type
        if not (pa.types.is_string(rejection_type) or pa.types.is_large_string(rejection_type)):
            raise ValueError("staged rejection marker column must be a string")


def _row_keys(table: pa.Table, target_generation: str) -> list[tuple[ReceiptKey | None, str | None]]:
    _validate_target_generation(target_generation)
    team_ids = table.column(TEAM_ID_COLUMN).to_pylist()
    source_ids = table.column(SOURCE_ID_COLUMN).to_pylist()
    copy_ids = table.column(COPY_ID_COLUMN).to_pylist()
    keys: list[tuple[ReceiptKey | None, str | None]] = []
    for team_id, source_id, copy_id in zip(team_ids, source_ids, copy_ids, strict=True):
        team_key = _team_key(team_id) if type(team_id) is int else None
        if team_key is None:
            keys.append((None, REASON_INVALID_TEAM_ID))
            continue
        if not valid_receipt_id(source_id) or not valid_receipt_id(copy_id):
            keys.append((None, REASON_INVALID_IDENTITY))
            continue
        keys.append((ReceiptKey(team_key, target_generation, source_id, copy_id), None))
    return keys


def _identities_from_row_keys(
    row_keys: Iterable[tuple[ReceiptKey | None, str | None]],
) -> tuple[tuple[str, str, str], ...] | None:
    identities: list[tuple[str, str, str]] = []
    for key, reason in row_keys:
        if key is None or reason is not None:
            return None
        identities.append((key.team_id, key.source_id, key.copy_id))
    identities.sort()
    return tuple(identities)


def row_identities(
    batch: pa.Table | StagedConversion,
    *,
    target_generation: str,
) -> tuple[tuple[str, str, str], ...]:
    """Canonical ``(team_id, source_id, copy_id)`` identities in row order."""
    if isinstance(batch, StagedConversion):
        counts = batch.rejection_counts()
        if counts:
            summary = ", ".join(f"{reason}={count}" for reason, count in sorted(counts.items()))
            raise StagingConversionHeld(
                f"holding staged identities of {len(batch.rejections)} message(s): "
                f"{sum(counts.values())} rejected ({summary})"
            )
        batch = batch.table
        if batch is None:
            return ()
    elif not isinstance(batch, pa.Table):
        raise TypeError("staged row identities require a staged Arrow table or StagedConversion")
    _validate_target_generation(target_generation)
    _validate_table(batch)
    if batch.num_rows == 0:
        return ()
    identities: list[tuple[str, str, str]] = []
    for key, reason in _row_keys(batch, target_generation):
        if key is None or reason is not None:
            raise ValueError(f"staged row has invalid identity: {reason or 'invalid'}")
        identities.append((key.team_id, key.source_id, key.copy_id))
    return tuple(identities)


def _staged_identities(table: pa.Table, target_generation: str) -> tuple[tuple[str, str, str], ...] | None:
    """Exact delivered identities for a staged publication, or None if invalid."""
    try:
        row_keys = _row_keys(table, target_generation)
    except Exception:
        return None
    return _identities_from_row_keys(row_keys)


_STAGED_PLAN_ATTRS = ("topic", "partition", "offset", "team_id", "source_id", "copy_id")


def _staged_copy_identities(
    planned_copies: Iterable[object] | None,
) -> tuple[tuple[str, int, int, str, str, str], ...]:
    """Validate and normalize a staged publication plan.

    Every entry must bind a Kafka coordinate to the exact staged copy
    ``(team_id, source_id, copy_id)``. Ordinary four-field recovery copies do
    not carry enough identity to prove a staged publication and are refused.
    """
    identities: list[tuple[str, int, int, str, str, str]] = []
    for item in planned_copies or ():
        to_wire = getattr(item, "to_wire", None)
        if callable(to_wire):
            values = tuple(to_wire())
        elif all(hasattr(item, attr) for attr in _STAGED_PLAN_ATTRS):
            values = tuple(getattr(item, attr) for attr in _STAGED_PLAN_ATTRS)
        elif isinstance(item, (str, bytes, bytearray)):
            raise ValueError("staged commit plan entry must be a six-field identity")
        else:
            try:
                values = tuple(item)
            except TypeError as exc:
                raise ValueError("staged commit plan entry must be a six-field identity") from exc
        if len(values) != len(_STAGED_PLAN_ATTRS):
            raise ValueError(
                "staged commit plan entries require full "
                "(topic, partition, offset, team_id, source_id, copy_id) identities"
            )
        topic, partition, offset, team_id, source_id, copy_id = values
        if not isinstance(topic, str) or not topic or "\x00" in topic:
            raise ValueError("staged commit plan entry has an invalid topic")
        if type(partition) is not int or partition < 0:
            raise ValueError("staged commit plan entry has an invalid partition")
        if type(offset) is not int or offset < 0:
            raise ValueError("staged commit plan entry has an invalid offset")
        team_key = _team_key(team_id)
        if team_key is None:
            raise ValueError("staged commit plan entry has an invalid team_id")
        if not valid_receipt_id(source_id) or not valid_receipt_id(copy_id):
            raise ValueError("staged commit plan entry has an invalid source_id or copy_id")
        identities.append((topic, partition, offset, team_key, source_id, copy_id))
    return tuple(identities)


def _unique_receipt_keys(
    row_keys: Iterable[tuple[ReceiptKey | None, str | None]],
) -> tuple[ReceiptKey, ...]:
    seen: dict[ReceiptKey, None] = {}
    for key, _reason in row_keys:
        if key is not None:
            seen.setdefault(key, None)
    return tuple(seen)


def receipt_keys(table: pa.Table | None, *, target_generation: str) -> tuple[ReceiptKey, ...]:
    """Unique receipt keys referenced by a staged table, in first-seen order."""
    _validate_target_generation(target_generation)
    if table is None:
        return ()
    _validate_table(table)
    return _unique_receipt_keys(_row_keys(table, target_generation))


def _classify_duplicate_groups(
    table: pa.Table,
    groups: Mapping[ReceiptKey, list[int]],
) -> tuple[dict[int, int], list[list[int]]]:
    """Split same-key row groups into identical drops and conflicting groups.

    Identical duplicates collapse to the first row; the returned map points
    every dropped row index at its kept row index. Conflicting groups retain
    every row index so callers can hold them as conflicting duplicates.
    """
    duplicate_groups = [indices for indices in groups.values() if len(indices) > 1]
    payload_index = table.schema.get_field_index(SOURCE_PAYLOAD_COLUMN)
    payload_column = table.column(payload_index) if duplicate_groups and payload_index >= 0 else None
    drops: dict[int, int] = {}
    conflicts: list[list[int]] = []
    for indices in duplicate_groups:
        identical = None
        if payload_column is not None:
            payloads = payload_column.take(indices).to_pylist()
            if all(isinstance(payload, str) and payload for payload in payloads):
                identical = len(set(payloads)) == 1
        if identical is None:
            rows = table.take(indices)
            first = rows.slice(0, 1)
            identical = all(rows.slice(i, 1).equals(first) for i in range(1, len(indices)))
        if identical:
            for index in indices[1:]:
                drops[index] = indices[0]
        else:
            conflicts.append(indices)
    return drops, conflicts


def identical_duplicate_drops(table: pa.Table, *, target_generation: str) -> dict[int, int]:
    """Map each dropped identical duplicate row to the row that publication keeps.

    A duplicate group shares the exact receipt key ``(team_id, source_id,
    copy_id)`` and has identical row contents. Publication collapses the group
    to its first row, so recovery must account for the dropped delivery
    offsets separately from the published copy.
    """
    _validate_target_generation(target_generation)
    _validate_table(table)
    if table.num_rows == 0:
        return {}
    groups: dict[ReceiptKey, list[int]] = {}
    for index, (key, reason) in enumerate(_row_keys(table, target_generation)):
        if key is None or reason is not None:
            continue
        groups.setdefault(key, []).append(index)
    drops, _conflicts = _classify_duplicate_groups(table, groups)
    return drops


@dataclass(frozen=True)
class _ReceiptJoinPlan:
    ready_clock: dict[int, datetime | None]
    ready_keys: dict[int, ReceiptKey]
    blocked_reason: dict[int, str]


def _plan_receipt_join(
    table: pa.Table,
    receipts: Iterable[Receipt | Mapping[str, object]],
    *,
    target_generation: str,
    row_keys: list[tuple[ReceiptKey | None, str | None]] | None = None,
) -> _ReceiptJoinPlan:
    _validate_target_generation(target_generation)
    by_key: dict[ReceiptKey, list[_Evidence]] = {}
    for raw in receipts:
        receipt = _coerce_receipt(raw)
        if receipt is None:
            continue
        try:
            key = receipt.key
        except ValueError:
            continue
        if key.target_generation != target_generation:
            continue
        by_key.setdefault(key, []).append(receipt.evidence())
    resolved = {key: _resolve_evidence(outcomes) for key, outcomes in by_key.items()}

    if row_keys is None:
        row_keys = _row_keys(table, target_generation)
    ready_clock: dict[int, datetime | None] = {}
    ready_keys: dict[int, ReceiptKey] = {}
    blocked_reason: dict[int, str] = {}
    for index, (key, reason) in enumerate(row_keys):
        if key is None:
            blocked_reason[index] = reason or REASON_INVALID_IDENTITY
            continue
        outcome = resolved.get(key)
        if outcome is None:
            blocked_reason[index] = REASON_MISSING_RECEIPT
            continue
        reason, inserted_at = outcome
        if reason is not None:
            blocked_reason[index] = reason
            continue
        ready_clock[index] = inserted_at
        ready_keys[index] = key

    groups: dict[ReceiptKey, list[int]] = {}
    for index, key in ready_keys.items():
        groups.setdefault(key, []).append(index)
    drops, conflicts = _classify_duplicate_groups(table, groups)
    for index in drops:
        ready_clock.pop(index)
        ready_keys.pop(index)
    for indices in conflicts:
        for index in indices:
            ready_clock.pop(index)
            ready_keys.pop(index)
            blocked_reason[index] = REASON_CONFLICTING_DUPLICATES

    return _ReceiptJoinPlan(ready_clock=ready_clock, ready_keys=ready_keys, blocked_reason=blocked_reason)


def _materialize_receipt_join(table: pa.Table, plan: _ReceiptJoinPlan) -> ReceiptJoin:
    ready_indices = sorted(plan.ready_clock)
    blocked_indices = sorted(plan.blocked_reason)

    ready: pa.Table | None = None
    if ready_indices:
        if len(ready_indices) == table.num_rows and ready_indices == list(range(table.num_rows)):
            ready = table
        else:
            ready = table.take(ready_indices)
        if SOURCE_PAYLOAD_COLUMN in ready.column_names:
            ready = ready.drop_columns([SOURCE_PAYLOAD_COLUMN])
        ready = ready.append_column(
            pa.field(INSERTED_AT_COLUMN, INSERTED_AT_TYPE, nullable=True),
            pa.array([plan.ready_clock[i] for i in ready_indices], type=INSERTED_AT_TYPE),
        )
        ready = ready.append_column(
            pa.field(SOURCE_INSERTED_AT_VERSION_COLUMN, SOURCE_INSERTED_AT_VERSION_TYPE, nullable=False),
            pa.array([SOURCE_INSERTED_AT_VERSION] * len(ready_indices), type=SOURCE_INSERTED_AT_VERSION_TYPE),
        )

    blocked = table.take(blocked_indices) if blocked_indices else None
    return ReceiptJoin(
        ready=ready,
        blocked=blocked,
        reasons=tuple(plan.blocked_reason[i] for i in blocked_indices),
    )


def join_receipts(
    table: pa.Table | None,
    receipts: Iterable[Receipt | Mapping[str, object]],
    *,
    target_generation: str,
) -> ReceiptJoin:
    """Join staged rows to receipts, holding missing or conflicting evidence.

    Rows are matched only by receipt key. Identical duplicate rows for one
    source/copy identity collapse to one ready row; differing duplicates block
    the whole group. Ready rows carry ``inserted_at`` and
    ``_source_inserted_at_version = 1``.
    """
    _validate_target_generation(target_generation)
    if table is None:
        return ReceiptJoin(None, None, ())
    _validate_table(table)
    if table.num_rows == 0:
        return ReceiptJoin(None, None, ())
    plan = _plan_receipt_join(table, receipts, target_generation=target_generation)
    return _materialize_receipt_join(table, plan)


class StagingEvidenceHeld(FlushHeld):
    """A staged flush cannot publish until every row has receipt evidence."""

    hold_reason = "staging_evidence"
    errors_total_type = "staging_evidence"


class StagingConversionHeld(FlushHeld):
    """A staged conversion with rejected messages must be held before publication."""

    hold_reason = "staging_conversion"
    errors_total_type = "staging_conversion"


class StagingGenerationHeld(FlushHeld):
    """The destination incarnation changed while a staged flush was pending."""

    hold_reason = "staging_generation"
    errors_total_type = "staging_generation"


def _rejection_summary_from_table(table: pa.Table) -> str | None:
    summaries: list[str] = []
    metadata = table.schema.metadata or {}
    raw = metadata.get(REJECTIONS_METADATA_KEY)
    if raw is not None:
        try:
            counts = json.loads(raw)
        except Exception:
            summaries.append(raw.decode("utf-8", errors="replace"))
        else:
            if isinstance(counts, dict) and all(
                isinstance(reason, str) and isinstance(count, int) and not isinstance(count, bool)
                for reason, count in counts.items()
            ):
                summaries.append(", ".join(f"{reason}={count}" for reason, count in sorted(counts.items())))
            else:
                summaries.append(raw.decode("utf-8", errors="replace"))
    if REJECTIONS_COLUMN in table.column_names:
        values = table.column(REJECTIONS_COLUMN).to_pylist()
        column_summaries = sorted({value for value in values if isinstance(value, str) and value})
        summaries.extend(column_summaries)
        if any(value is not None and not isinstance(value, str) for value in values):
            summaries.append("invalid rejection marker")
    unique = list(dict.fromkeys(summary for summary in summaries if summary))
    return "; ".join(unique) if unique else None


def _published_schema(schema: pa.Schema) -> pa.Schema:
    """Schema of the rows a staged batch will publish, before receipt evidence."""
    fields = [schema.field(i) for i, name in enumerate(schema.names) if name not in _PRIVATE_COLUMNS]
    fields.append(pa.field(INSERTED_AT_COLUMN, INSERTED_AT_TYPE, nullable=True))
    fields.append(pa.field(SOURCE_INSERTED_AT_VERSION_COLUMN, SOURCE_INSERTED_AT_VERSION_TYPE, nullable=False))
    return pa.schema(fields)


def _accepts_keyword(fn, name: str) -> bool:
    try:
        parameters = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    parameter = parameters.get(name)
    return parameter is not None and parameter.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _evidence_field(value: bytes) -> bytes:
    return len(value).to_bytes(8, "big") + value


def _evidence_clock(value: datetime | None) -> bytes:
    if value is None:
        return b"n"
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        return b"x"
    utc = value.astimezone(UTC)
    delta = utc - _EPOCH
    micros = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    return b"t" + str(micros).encode("ascii")


def staged_evidence_digest(
    entries: Iterable[tuple[Sequence[object], int | None, datetime | None]],
) -> str:
    """Canonical digest of receipt-derived rows.

    Each entry is ``(key_fields, presence_version, inserted_at)``. Rows are
    sorted by their canonical encoding so chunk layout, Arrow offsets and row
    order do not affect the digest, while swapping evidence between receipt
    keys or changing an explicit null does. ``None`` is a distinct value for
    both the presence marker and the clock.
    """
    rows: list[tuple[tuple[str, ...], str, str]] = []
    for key_fields, version, clock in entries:
        values = tuple(str(value) for value in key_fields)
        version_token = "n" if version is None else "i" + str(version)
        clock_token = _evidence_clock(clock).decode("ascii")
        rows.append((values, version_token, clock_token))

    def sort_key(row: tuple[tuple[str, ...], str, str]):
        values, version_token, clock_token = row
        fields = tuple((1 + len(value.encode("utf-8")), "s", value) for value in values)
        return fields + (
            (len(version_token), version_token[0], version_token[1:]),
            (len(clock_token), clock_token[0], clock_token[1:]),
        )

    rows.sort(key=sort_key)
    digest = hashlib.sha256()
    digest.update(b"staged-evidence-v2\0")
    digest.update(len(rows).to_bytes(8, "big"))
    for values, version_token, clock_token in rows:
        fields = [_evidence_field(b"s" + value.encode("utf-8")) for value in values]
        fields.append(_evidence_field(version_token.encode("ascii")))
        fields.append(_evidence_field(clock_token.encode("ascii")))
        row = b"".join(fields)
        digest.update(len(row).to_bytes(8, "big"))
        digest.update(row)
    return digest.hexdigest()


def plan_evidence_entries(
    plan: _ReceiptJoinPlan,
) -> tuple[tuple[tuple[object, ...], int, datetime | None], ...]:
    entries = []
    for index in sorted(plan.ready_keys):
        key = plan.ready_keys[index]
        entries.append(
            (
                (key.team_id, key.target_generation, key.source_id, key.copy_id),
                SOURCE_INSERTED_AT_VERSION,
                plan.ready_clock.get(index),
            )
        )
    return tuple(entries)


def plan_evidence_digest(plan: _ReceiptJoinPlan) -> str:
    return staged_evidence_digest(plan_evidence_entries(plan))


MAX_STAGED_EVIDENCE_MANIFEST_BYTES = 8192


def staged_evidence_key_digest(key_fields: Sequence[object]) -> str:
    digest = hashlib.sha256()
    digest.update(b"staged-evidence-key-v1\0")
    for value in key_fields:
        encoded = str(value).encode("utf-8")
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()


def staged_evidence_manifest(
    entries: Iterable[tuple[Sequence[object], int | None, datetime | None]],
) -> str | None:
    """Compact key-hashed evidence manifest for small staged publications.

    Rows are serialized as they are read and building stops at the byte cap, so
    large publications do not allocate or sort a manifest they cannot store.
    """
    encoded_rows: list[str] = []
    size = 2  # the enclosing JSON array brackets
    for key_fields, version, clock in entries:
        row = json.dumps(
            [
                staged_evidence_key_digest(key_fields),
                version,
                _evidence_clock(clock).decode("ascii"),
            ],
            separators=(",", ":"),
            ensure_ascii=True,
        )
        size += len(row) + (1 if encoded_rows else 0)
        if size > MAX_STAGED_EVIDENCE_MANIFEST_BYTES:
            return None
        encoded_rows.append(row)
    encoded_rows.sort()
    return "[" + ",".join(encoded_rows) + "]"


def staged_evidence_entries_match_manifest(
    entries: Iterable[tuple[Sequence[object], int | None, datetime | None]],
    manifest: str | None,
) -> bool:
    if not isinstance(manifest, str) or not manifest:
        return False
    try:
        rows = json.loads(manifest)
    except Exception:
        return False
    if not isinstance(rows, list):
        return False
    stored: dict[str, tuple[int | None, str]] = {}
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            return False
        key_digest, version, clock_token = row
        if (
            not isinstance(key_digest, str)
            or not isinstance(clock_token, str)
            or (version is not None and type(version) is not int)
            or key_digest in stored
        ):
            return False
        stored[key_digest] = (version, clock_token)
    for key_fields, version, clock in entries:
        found = stored.get(staged_evidence_key_digest(key_fields))
        if found is None or found[0] != version or found[1] != _evidence_clock(clock).decode("ascii"):
            return False
    return True


class StagedSink:
    """Sink wrapper that joins staged rows to receipts before publication.

    Any blocked row holds the entire flush by raising ``StagingEvidenceHeld``
    before the wrapped sink is called. Published rows omit the private
    ``source_id``, ``copy_id`` and source-payload digest columns while
    retaining ``inserted_at`` and ``_source_inserted_at_version``.

    Receipts are looked up against the destination table UUID returned by the
    wrapped sink before publication, never a configured generation. The first
    resolved UUID is bound for this sink; a changed UUID (a recreated table)
    holds the flush before receipt lookup or publication.
    """

    def __init__(
        self,
        sink,
        *,
        target_generation: str | None = None,
        receipt_lookup: Callable[[Iterable[ReceiptKey]], Iterable[Receipt | Mapping[str, object]]],
    ) -> None:
        if not callable(receipt_lookup):
            raise TypeError("StagedSink requires a callable receipt_lookup")
        if target_generation is not None:
            _validate_target_generation(target_generation)
        require_columns = getattr(sink, "require_columns", None)
        if require_columns is None:
            raise TypeError("StagedSink requires a sink that supports require_columns()")
        if (
            getattr(sink, "prepare_staged_generation", None) is None
            and getattr(sink, "staged_generation", None) is None
            and getattr(sink, "live_staged_generation", None) is None
            and target_generation is None
        ):
            raise TypeError("StagedSink requires target_generation or a sink that reports its destination generation")
        self._required_columns = {
            TEAM_ID_COLUMN: pa.int64(),
            INSERTED_AT_COLUMN: INSERTED_AT_TYPE,
            SOURCE_INSERTED_AT_VERSION_COLUMN: SOURCE_INSERTED_AT_VERSION_TYPE,
        }
        require_columns(self._required_columns)
        self._require_columns_when_present = getattr(sink, "require_columns_when_present", None)
        if self._require_columns_when_present is not None:
            self._require_columns_when_present((EVENT_UUID_COLUMN,))
        require_row_exact = getattr(sink, "require_row_exact_writes", None)
        if require_row_exact is not None:
            require_row_exact()
        self._sink = sink
        self._target_generation = target_generation
        self._receipt_lookup = receipt_lookup
        owner = getattr(receipt_lookup, "__self__", None)
        timeout_s = getattr(receipt_lookup, "timeout_s", None)
        if timeout_s is None:
            timeout_s = getattr(owner, "timeout_s", None)
        self._receipt_lookup_timeout_s = (
            float(timeout_s)
            if isinstance(timeout_s, int | float) and not isinstance(timeout_s, bool) and timeout_s > 0
            else 0.0
        )
        self._generation: str | None = None
        self._last_write_copy_ids: tuple[str, ...] = ()
        self._last_evidence_digest: str | None = None
        self._inner_write_attempted = False
        self._last_write_replayed = False

    @staticmethod
    def row_copy_ids(batch: pa.Table | StagedConversion) -> tuple[str, ...]:
        """Return the immutable copy ID for each staged row before stripping it."""
        if isinstance(batch, StagedConversion):
            counts = batch.rejection_counts()
            if counts:
                summary = ", ".join(f"{reason}={count}" for reason, count in sorted(counts.items()))
                raise StagingConversionHeld(
                    f"holding flush of {len(batch.rejections)} message(s): {sum(counts.values())} rejected ({summary})"
                )
            batch = batch.table
            if batch is None:
                return ()
        elif not isinstance(batch, pa.Table):
            raise TypeError("StagedSink.row_copy_ids requires a staged Arrow table or StagedConversion")
        _validate_table(batch)
        if batch.num_rows == 0:
            return ()
        values = batch.column(COPY_ID_COLUMN).to_pylist()
        for value in values:
            if not valid_receipt_id(value):
                raise ValueError("staged row has an invalid copy_id")
        return tuple(values)

    @property
    def last_write_copy_ids(self) -> tuple[str, ...]:
        """Copy IDs of the last batch that reached receipt join and publication."""
        return self._last_write_copy_ids

    def last_write_was_pre_submit(self) -> bool:
        if not self._inner_write_attempted:
            return True
        return getattr(self._sink, "last_write_was_pre_submit", lambda: True)()

    def last_write_was_definitive_refusal(self) -> bool:
        if not self._inner_write_attempted:
            return False
        return getattr(self._sink, "last_write_was_definitive_refusal", lambda: False)()

    def last_write_was_replay(self) -> bool:
        if not self._inner_write_attempted:
            return self._last_write_replayed
        return getattr(self._sink, "last_write_was_replay", lambda: False)()

    def last_evidence_digest(self) -> str | None:
        """Evidence digest verified by the last staged write, if any."""
        getter = getattr(self._sink, "last_verified_evidence_digest", None)
        if callable(getter):
            digest = getter()
            if isinstance(digest, str) and digest:
                return digest
        if isinstance(self._last_evidence_digest, str) and self._last_evidence_digest:
            return self._last_evidence_digest
        getter = getattr(self._sink, "prepared_evidence_digest", None)
        if callable(getter):
            digest = getter()
            if isinstance(digest, str) and digest:
                return digest
        return None

    def last_write_failure_confirmed_pre_send(self) -> bool:
        if not self._inner_write_attempted:
            return False
        getter = getattr(self._sink, "last_write_failure_confirmed_pre_send", None)
        return bool(getter()) if callable(getter) else False

    def prepared_may_have_been_submitted(self) -> bool:
        if not self._inner_write_attempted:
            return False
        getter = getattr(self._sink, "prepared_may_have_been_submitted", None)
        return bool(getter()) if callable(getter) else True

    def _accept_generation(self, generation: object, *, expected: str | None = None) -> str:
        if not valid_receipt_id(generation):
            raise StagingGenerationHeld("destination sink did not return a valid table generation")
        if expected is not None and generation != expected:
            raise StagingGenerationHeld(
                f"destination table generation changed from {expected} to {generation}; "
                "refusing staged publication against a recreated destination"
            )
        if self._generation is None:
            self._generation = generation
        elif generation != self._generation:
            raise StagingGenerationHeld(
                f"destination table generation changed from {self._generation} to {generation}; "
                "refusing staged publication against a recreated destination"
            )
        return self._generation

    def _bind_generation(self, schema: pa.Schema, *, expected_generation: str | None = None) -> str:
        if expected_generation is not None:
            pinned = getattr(self._sink, "prepare_pinned_generation", None)
            if callable(pinned):
                try:
                    pinned_generation = pinned(expected_generation)
                except Exception as exc:
                    if getattr(exc, "generation_changed", False):
                        raise StagingGenerationHeld(str(exc)) from None
                    raise
                if pinned_generation != expected_generation:
                    raise StagingGenerationHeld(
                        f"destination table generation changed from {expected_generation} to {pinned_generation}; "
                        "refusing staged publication against a recreated destination"
                    )
                return self._accept_generation(pinned_generation)
            prepare = getattr(self._sink, "prepare_staged_generation", None)
            if prepare is not None:
                try:
                    parameters = inspect.signature(prepare).parameters
                except (TypeError, ValueError):
                    parameters = {}
                try:
                    if "expected_table_uuid" in parameters:
                        generation = prepare(schema, expected_table_uuid=expected_generation)
                    else:
                        generation = prepare(schema)
                except Exception as exc:
                    if getattr(exc, "generation_changed", False):
                        raise StagingGenerationHeld(str(exc)) from None
                    raise
                if generation != expected_generation:
                    raise StagingGenerationHeld(
                        f"destination table generation changed from {expected_generation} to {generation}; "
                        "refusing staged publication against a recreated destination"
                    )
                return self._accept_generation(generation)
            getter = getattr(self._sink, "staged_generation", None)
            if callable(getter):
                generation = getter()
                if generation is None:
                    raise StagingGenerationHeld("live destination table is missing; refusing staged publication")
                if generation != expected_generation:
                    raise StagingGenerationHeld(
                        f"destination table generation changed from {expected_generation} to {generation}; "
                        "refusing staged publication against a recreated destination"
                    )
                return self._accept_generation(generation)
            return self._accept_generation(expected_generation)
        prepare = getattr(self._sink, "prepare_staged_generation", None)
        if prepare is not None:
            try:
                return self._accept_generation(prepare(schema))
            except Exception as exc:
                if getattr(exc, "generation_changed", False):
                    raise StagingGenerationHeld(str(exc)) from None
                raise
        getter = getattr(self._sink, "staged_generation", None)
        if getter is None:
            raise StagingGenerationHeld("destination sink cannot report its table generation")
        generation = getter()
        if generation is None:
            raise StagingGenerationHeld("live destination table is missing; refusing staged publication")
        return self._accept_generation(generation)

    def commit_key(self, scope, kafka_offsets, planned_copies=None):
        """Staged-only publication key bound to the live generation and planned copies.

        Recovery passes the planned copies for an attempt so the key binds every
        offset to its exact copy identity. Normal writes derive their key from
        the staged rows' immutable ``(team_id, source_id, copy_id)`` identities.
        """
        staged_key_fn = getattr(self._sink, "staged_commit_key", None)
        if callable(staged_key_fn):
            if planned_copies is None:
                return None
            try:
                identities = _staged_copy_identities(planned_copies)
            except (TypeError, ValueError):
                return None
            return staged_key_fn(
                getattr(scope, "generation", None),
                kafka_offsets,
                identities,
                stream_identity=getattr(scope, "stream_identity", None),
            )
        inner_commit = getattr(self._sink, "commit_key", None)
        if callable(inner_commit):
            return inner_commit(scope, kafka_offsets, planned_copies=planned_copies)
        return None

    def commit_key_matches(self, scope, kafka_offsets, planned_copies, commit_key) -> bool:
        """Whether ``commit_key`` is this staged publication's exact plan key.

        Recovery uses this to reject ordinary writer keys and legacy recovery
        keys for staged attempts instead of accepting any key that merely
        matches the generic recovery derivation.
        """
        if not isinstance(commit_key, str) or not commit_key:
            return False
        staged_key_fn = getattr(self._sink, "staged_commit_key", None)
        if callable(staged_key_fn):
            try:
                identities = _staged_copy_identities(planned_copies)
            except (TypeError, ValueError):
                return False
            expected = staged_key_fn(
                getattr(scope, "generation", None),
                kafka_offsets,
                identities,
                stream_identity=getattr(scope, "stream_identity", None),
            )
            return expected is not None and commit_key == expected
        inner_matches = getattr(self._sink, "commit_key_matches", None)
        if callable(inner_matches):
            return bool(inner_matches(scope, kafka_offsets, planned_copies, commit_key))
        return False

    def _getter_only_generation(self) -> bool:
        return (
            callable(getattr(self._sink, "staged_generation", None))
            and not callable(getattr(self._sink, "prepare_pinned_generation", None))
            and not callable(getattr(self._sink, "prepare_staged_generation", None))
        )

    def _resolves_generation_dynamically(self) -> bool:
        return any(
            callable(getattr(self._sink, name, None))
            for name in (
                "prepare_pinned_generation",
                "prepare_staged_generation",
                "live_staged_generation",
                "staged_generation",
            )
        )

    def _require_pinned_write_support(self) -> None:
        try:
            parameters = inspect.signature(self._sink.write).parameters
        except (TypeError, ValueError):
            parameters = {}
        if "expected_table_uuid" not in parameters:
            raise StagingGenerationHeld(
                "destination sink reports its generation dynamically but cannot pin publication to expected_table_uuid"
            )

    def write(self, batch: pa.Table | StagedConversion, **write_kwargs) -> int:
        self._last_write_copy_ids = ()
        self._last_evidence_digest = None
        self._inner_write_attempted = False
        self._last_write_replayed = False
        reset_verified = getattr(self._sink, "reset_last_verified_evidence_digest", None)
        if callable(reset_verified):
            reset_verified()
        if isinstance(batch, StagedConversion):
            counts = batch.rejection_counts()
            if counts:
                summary = ", ".join(f"{reason}={count}" for reason, count in sorted(counts.items()))
                raise StagingConversionHeld(
                    f"holding flush of {len(batch.rejections)} message(s): {sum(counts.values())} rejected ({summary})"
                )
            batch = batch.table
            if batch is None:
                return 0
        elif not isinstance(batch, pa.Table):
            raise TypeError("StagedSink.write requires a staged Arrow table or StagedConversion")
        summary = _rejection_summary_from_table(batch)
        if summary is not None:
            raise StagingConversionHeld(
                f"holding flush of {batch.num_rows} converted row(s): staged conversion rejected messages ({summary})"
            )
        _validate_table(batch)
        if batch.num_rows == 0:
            return 0
        if self._require_columns_when_present is None:
            required = dict(self._required_columns)
            if EVENT_UUID_COLUMN in batch.column_names:
                required[EVENT_UUID_COLUMN] = batch.schema.field(EVENT_UUID_COLUMN).type
            self._sink.require_columns(required)
        kafka_offsets = write_kwargs.get("kafka_offsets")
        expected_uuid = write_kwargs.get("expected_table_uuid")
        commit_key = write_kwargs.get("commit_key")
        commit_plan = write_kwargs.pop("commit_plan", None)
        stream_identity = write_kwargs.pop("stream_identity", getattr(self._sink, "_stream_identity", None))
        staged_key_fn = getattr(self._sink, "staged_commit_key", None)
        live_generation_fn = getattr(self._sink, "live_staged_generation", None)
        staged_receipt_fn = getattr(self._sink, "reconcile_staged_receipt", None)
        staged_key_supported = callable(staged_key_fn) and callable(live_generation_fn) and callable(staged_receipt_fn)
        dynamic_generation = self._resolves_generation_dynamically()
        getter_only = self._getter_only_generation()
        if dynamic_generation:
            self._require_pinned_write_support()
        pinned_generation = (
            expected_uuid if expected_uuid is not None else (self._generation or self._target_generation)
        )
        if (
            expected_uuid is not None
            and self._target_generation is not None
            and expected_uuid != self._target_generation
        ):
            raise StagingGenerationHeld(
                f"destination table generation is {self._target_generation!r}, but this staged flush is pinned "
                f"to {expected_uuid!r}; refusing receipt lookup or publication"
            )
        if expected_uuid is not None and self._generation is not None and expected_uuid != self._generation:
            raise StagingGenerationHeld(
                f"destination table generation changed from {self._generation} to {expected_uuid}; "
                "refusing receipt lookup or publication"
            )
        staged_key = commit_key
        staged_key_generation: str | None = None
        live_generation: str | None = None
        decoded_generation: str | None = None
        decoded_row_keys: list[tuple[ReceiptKey | None, str | None]] | None = None
        decoded_identities: tuple[tuple[str, str, str], ...] | None = None

        def decode_staged_rows(generation: str):
            nonlocal decoded_generation, decoded_row_keys, decoded_identities
            if decoded_generation != generation:
                try:
                    row_keys = _row_keys(batch, generation)
                except Exception:
                    decoded_row_keys = None
                    decoded_identities = None
                else:
                    decoded_row_keys = row_keys
                    decoded_identities = _identities_from_row_keys(row_keys)
                decoded_generation = generation
            return decoded_row_keys, decoded_identities

        if pinned_generation is not None and callable(live_generation_fn):
            live_generation = live_generation_fn()
            if live_generation != pinned_generation:
                raise StagingGenerationHeld(
                    f"destination table generation is {live_generation!r}, but this staged flush is pinned "
                    f"to {pinned_generation!r}; refusing receipt lookup or publication"
                )
            self._accept_generation(live_generation)
        if commit_key is not None:
            if not staged_key_supported or not kafka_offsets:
                raise StagingEvidenceHeld("explicit staged commit key requires a live staged sink with Kafka offsets")
            if commit_plan is None:
                raise StagingEvidenceHeld("explicit staged commit key requires an exact verified copy plan")
            if live_generation is None:
                live_generation = live_generation_fn()
            if pinned_generation is not None and live_generation != pinned_generation:
                raise StagingGenerationHeld(
                    f"destination table generation is {live_generation!r}, but this staged flush is pinned "
                    f"to {pinned_generation!r}; refusing receipt lookup or publication"
                )
            if live_generation is None:
                raise StagingGenerationHeld(
                    "live destination table is missing; refusing to reconcile an explicit staged commit key"
                )
            self._accept_generation(live_generation)
            try:
                plan_identities = _staged_copy_identities(commit_plan)
            except (TypeError, ValueError) as exc:
                raise StagingEvidenceHeld(
                    "explicit staged commit key requires full (topic, partition, offset, team_id, source_id, copy_id) "
                    f"plan identities: {exc}"
                ) from None
            expected_key = staged_key_fn(
                live_generation,
                kafka_offsets,
                plan_identities,
                stream_identity=stream_identity,
            )
            if expected_key is None or commit_key != expected_key:
                raise StagingEvidenceHeld(
                    "explicit staged commit key does not match the live generation, offsets, "
                    "stream identity and verified copy plan"
                )
            _batch_row_keys, batch_identities = decode_staged_rows(live_generation)
            if batch_identities is None:
                raise StagingEvidenceHeld("explicit staged commit key copy plan does not match the staged rows")
            plan_full_identities = sorted(
                (team_id, source_id, copy_id) for _, _, _, team_id, source_id, copy_id in plan_identities
            )
            if plan_full_identities != list(batch_identities):
                raise StagingEvidenceHeld("explicit staged commit key copy plan does not match the staged rows")
            staged_key_generation = live_generation
        if staged_key is None and staged_key_supported and kafka_offsets:
            if live_generation is None:
                live_generation = live_generation_fn()
            if pinned_generation is not None and live_generation != pinned_generation:
                raise StagingGenerationHeld(
                    f"destination table generation is {live_generation!r}, but this staged flush is pinned "
                    f"to {pinned_generation!r}; refusing receipt lookup or publication"
                )
            if live_generation is not None:
                self._accept_generation(live_generation)
                _batch_row_keys, identities = decode_staged_rows(live_generation)
                if identities is not None:
                    derived = staged_key_fn(
                        live_generation,
                        kafka_offsets,
                        identities,
                        stream_identity=stream_identity,
                    )
                    if derived is not None:
                        staged_key = derived
                        staged_key_generation = live_generation

        def sink_hook(name):
            if name in getattr(self._sink, "__dict__", {}) or callable(getattr(type(self._sink), name, None)):
                return getattr(self._sink, name)
            return None

        reconcile = sink_hook("reconcile_prepared")
        prepared_evidence_digest_fn = sink_hook("prepared_evidence_digest")
        prepared_evidence_matches_fn = sink_hook("prepared_evidence_matches")
        prepared_commit_key_fn = sink_hook("prepared_commit_key")
        prepared_reused_key_fn = sink_hook("prepared_reused_key")
        prepared_maybe_submitted_fn = sink_hook("prepared_may_have_been_submitted")
        reused_prepared_key = prepared_reused_key_fn() if callable(prepared_reused_key_fn) else None
        prepared_reused = (
            bool(kafka_offsets)
            and isinstance(reused_prepared_key, str)
            and bool(reused_prepared_key)
            and (staged_key is None or reused_prepared_key == staged_key)
        )
        defer_prepared_reconcile = (
            bool(kafka_offsets)
            and callable(prepared_evidence_digest_fn)
            and callable(prepared_evidence_matches_fn)
            and prepared_evidence_digest_fn() is not None
            and not prepared_reused
            and (not callable(prepared_commit_key_fn) or staged_key is None or prepared_commit_key_fn() == staged_key)
        )
        prepared_pre_send_only = callable(prepared_maybe_submitted_fn) and prepared_maybe_submitted_fn() is False
        staged_receipt_evidence_fn = sink_hook("reconcile_staged_receipt_with_evidence")
        partial_receipt_evidence_fn = sink_hook("reconcile_staged_receipt_with_partial_evidence")
        defer_staged_receipt = bool(kafka_offsets) and callable(staged_receipt_evidence_fn)

        def reconcile_prepared_now(staged_evidence_digest: str | None = None) -> int | None:
            if reconcile is None or not kafka_offsets or (staged_key_supported and staged_key is None):
                return None
            reconcile_kwargs = {}
            if pinned_generation is not None:
                reconcile_kwargs["expected_table_uuid"] = pinned_generation
            if staged_key is not None:
                reconcile_kwargs["commit_key"] = staged_key
            if staged_evidence_digest is not None and _accepts_keyword(reconcile, "staged_evidence_digest"):
                reconcile_kwargs["staged_evidence_digest"] = staged_evidence_digest
            self._inner_write_attempted = True
            try:
                replayed = (
                    reconcile(kafka_offsets, **reconcile_kwargs) if reconcile_kwargs else reconcile(kafka_offsets)
                )
            except Exception as exc:
                if getattr(exc, "generation_changed", False):
                    raise StagingGenerationHeld(str(exc)) from None
                if getattr(exc, "staged_evidence_changed", False):
                    raise StagingEvidenceHeld(str(exc)) from None
                raise
            if replayed is not None:
                if live_generation is not None:
                    self._accept_generation(live_generation)
                elif pinned_generation is not None:
                    self._accept_generation(pinned_generation)
                self._last_write_replayed = True
            self._inner_write_attempted = False
            return replayed

        def check_live_generation_after_reconcile() -> None:
            if not callable(live_generation_fn):
                return
            current_live = live_generation_fn()
            expected_live = (
                pinned_generation if pinned_generation is not None else (self._generation or self._target_generation)
            )
            if current_live is None:
                raise StagingGenerationHeld("live destination table is missing; refusing staged publication")
            if expected_live is not None and current_live != expected_live:
                raise StagingGenerationHeld(
                    f"destination table generation changed from {expected_live} to {current_live}; "
                    "refusing staged publication against a recreated destination"
                )
            self._accept_generation(current_live)

        if not defer_prepared_reconcile and not prepared_reused:
            replayed = reconcile_prepared_now()
            if replayed is not None:
                return replayed
        if (
            staged_key_supported
            and kafka_offsets
            and not defer_prepared_reconcile
            and not defer_staged_receipt
            and not prepared_reused
        ):
            if live_generation is None:
                live_generation = live_generation_fn()
            if pinned_generation is not None and live_generation != pinned_generation:
                raise StagingGenerationHeld(
                    f"destination table generation is {live_generation!r}, but this staged flush is pinned "
                    f"to {pinned_generation!r}; refusing receipt lookup or publication"
                )
            if live_generation is not None:
                self._accept_generation(live_generation)
                if staged_key is not None and callable(staged_receipt_fn):
                    try:
                        confirmed = staged_receipt_fn(staged_key, expected_table_uuid=live_generation)
                    except Exception as exc:
                        if "commit-receipt read permission" not in str(exc):
                            raise
                        confirmed = False
                    if confirmed:
                        self._accept_generation(live_generation)
                        self._last_write_replayed = True
                        return 0
            elif staged_key is not None:
                raise StagingGenerationHeld(
                    "live destination table is missing; refusing to reconcile an explicit staged commit key"
                )
        bind_expected = (
            pinned_generation if pinned_generation is not None else (staged_key_generation or live_generation)
        )
        generation = self._bind_generation(
            _published_schema(batch.schema),
            expected_generation=bind_expected,
        )
        if callable(staged_key_fn) and kafka_offsets:
            if staged_key_generation is not None and staged_key_generation != generation:
                raise StagingGenerationHeld(
                    f"destination table generation changed from {staged_key_generation} to {generation}; "
                    "refusing to reuse a staged commit key from another incarnation"
                )
            if staged_key is None:
                _batch_row_keys, identities = decode_staged_rows(generation)
                if identities is not None:
                    derived = staged_key_fn(
                        generation,
                        kafka_offsets,
                        identities,
                        stream_identity=stream_identity,
                    )
                    if derived is not None:
                        staged_key = derived
                        staged_key_generation = generation
        if decoded_generation == generation and decoded_row_keys is not None:
            row_keys = decoded_row_keys
        else:
            row_keys = _row_keys(batch, generation)
        keys = _unique_receipt_keys(row_keys)
        try:
            plan = _plan_receipt_join(
                batch,
                self._receipt_lookup(keys),
                target_generation=generation,
                row_keys=row_keys,
            )
        except TimeoutError as exc:
            raise StagingEvidenceHeld(
                f"holding flush of {batch.num_rows} row(s): receipt lookup timed out ({exc})"
            ) from None
        evidence_entries = plan_evidence_entries(plan)
        evidence_digest = staged_evidence_digest(evidence_entries)
        self._last_evidence_digest = evidence_digest
        if plan.blocked_reason:
            missing_only = all(reason == REASON_MISSING_RECEIPT for reason in plan.blocked_reason.values())
            if missing_only:
                if prepared_reused:
                    if evidence_entries:
                        if not callable(partial_receipt_evidence_fn) or staged_key is None or not kafka_offsets:
                            raise StagingEvidenceHeld(
                                "holding flush: available receipt evidence cannot be verified against the "
                                "published snapshot"
                            )
                        try:
                            verified = partial_receipt_evidence_fn(
                                staged_key,
                                evidence_entries,
                                expected_table_uuid=generation,
                            )
                        except Exception as exc:
                            if getattr(exc, "staged_evidence_changed", False):
                                raise StagingEvidenceHeld(str(exc)) from None
                            raise
                        if not verified:
                            raise StagingEvidenceHeld(
                                "holding flush: available receipt evidence does not match the published snapshot"
                            )
                        acknowledge = sink_hook("acknowledge_staged_replay")
                        if callable(acknowledge):
                            try:
                                replayed = acknowledge(
                                    staged_key,
                                    expected_table_uuid=generation,
                                )
                            except Exception as exc:
                                if getattr(exc, "generation_changed", False):
                                    raise StagingGenerationHeld(str(exc)) from None
                                if getattr(exc, "staged_evidence_changed", False):
                                    raise StagingEvidenceHeld(str(exc)) from None
                                raise
                            if replayed is not None:
                                self._accept_generation(generation)
                                self._last_write_replayed = True
                                return replayed
                    replayed = reconcile_prepared_now()
                    if replayed is not None:
                        return replayed
                    check_live_generation_after_reconcile()
                elif defer_prepared_reconcile:
                    subset_matches = sink_hook("prepared_evidence_matches_subset")
                    if evidence_entries and (not callable(subset_matches) or not subset_matches(evidence_entries)):
                        raise StagingEvidenceHeld(
                            "holding flush: receipt evidence conflicts with the prepared staged payload"
                        )
                    replayed = reconcile_prepared_now()
                    if replayed is not None:
                        return replayed
                    check_live_generation_after_reconcile()
                elif (
                    evidence_entries
                    and staged_key is not None
                    and kafka_offsets
                    and callable(partial_receipt_evidence_fn)
                ):
                    try:
                        if partial_receipt_evidence_fn(
                            staged_key,
                            evidence_entries,
                            expected_table_uuid=generation,
                        ):
                            self._accept_generation(generation)
                            self._last_write_replayed = True
                            return 0
                    except Exception as exc:
                        if getattr(exc, "staged_evidence_changed", False):
                            raise StagingEvidenceHeld(str(exc)) from None
                        raise
                elif not evidence_entries and staged_key is not None and kafka_offsets and callable(staged_receipt_fn):
                    try:
                        if staged_receipt_fn(staged_key, expected_table_uuid=generation):
                            self._accept_generation(generation)
                            self._last_write_replayed = True
                            return 0
                    except Exception as exc:
                        if "commit-receipt read permission" not in str(exc):
                            raise
                        raise StagingEvidenceHeld(str(exc)) from None
            counts = Counter(plan.blocked_reason.values())
            summary = ", ".join(f"{reason}={count}" for reason, count in sorted(counts.items()))
            raise StagingEvidenceHeld(
                f"holding flush of {batch.num_rows} row(s): {len(plan.blocked_reason)} row(s) "
                f"lack publishable receipt evidence ({summary})"
            )
        joined = _materialize_receipt_join(batch, plan)
        if joined.ready is None:
            return 0
        self._last_write_copy_ids = tuple(joined.ready.column(COPY_ID_COLUMN).to_pylist())
        drop = [name for name in _PRIVATE_COLUMNS if name in joined.ready.column_names]
        published = joined.ready.drop_columns(drop)
        if getter_only:
            live_generation = getattr(self._sink, "staged_generation")()
            if live_generation != generation:
                raise StagingGenerationHeld(
                    f"destination table generation changed from {generation} to {live_generation!r}; "
                    "refusing staged publication"
                )
        if prepared_reused:
            check_live_generation_after_reconcile()
            replayed = reconcile_prepared_now(staged_evidence_digest=evidence_digest)
            if replayed is not None:
                return replayed
        if defer_prepared_reconcile:
            matches_kwargs = (
                {"staged_evidence_digest": evidence_digest}
                if _accepts_keyword(prepared_evidence_matches_fn, "staged_evidence_digest")
                else {}
            )
            if not prepared_evidence_matches_fn(published, **matches_kwargs):
                if not prepared_pre_send_only:
                    raise StagingEvidenceHeld(
                        "holding flush: receipt evidence conflicts with the prepared staged payload"
                    )
                replayed = reconcile_prepared_now(staged_evidence_digest=evidence_digest)
                if replayed is not None:
                    return replayed
                check_live_generation_after_reconcile()
            else:
                replayed = reconcile_prepared_now()
                if replayed is not None:
                    return replayed
                check_live_generation_after_reconcile()
        elif defer_staged_receipt and staged_key is not None and kafka_offsets:
            check_live_generation_after_reconcile()
            evidence_kwargs = (
                {"staged_evidence_digest": evidence_digest}
                if _accepts_keyword(staged_receipt_evidence_fn, "staged_evidence_digest")
                else {}
            )
            try:
                if staged_receipt_evidence_fn(staged_key, published, expected_table_uuid=generation, **evidence_kwargs):
                    self._accept_generation(generation)
                    self._last_write_replayed = True
                    return 0
            except Exception as exc:
                if getattr(exc, "staged_evidence_changed", False):
                    raise StagingEvidenceHeld(str(exc)) from None
                raise
        inner_write_kwargs = dict(write_kwargs)
        if staged_key is not None and callable(staged_key_fn):
            inner_write_kwargs["commit_key"] = staged_key
        if callable(staged_key_fn) or dynamic_generation:
            inner_write_kwargs["expected_table_uuid"] = generation
        if _accepts_keyword(self._sink.write, "staged_evidence_digest"):
            inner_write_kwargs["staged_evidence_digest"] = evidence_digest
        if _accepts_keyword(self._sink.write, "staged_evidence_entries"):
            inner_write_kwargs["staged_evidence_entries"] = evidence_entries
        self._inner_write_attempted = True
        try:
            return self._sink.write(published, **inner_write_kwargs)
        except Exception as exc:
            if getattr(exc, "generation_changed", False):
                raise StagingGenerationHeld(str(exc)) from None
            if getattr(exc, "staged_evidence_changed", False):
                raise StagingEvidenceHeld(str(exc)) from None
            raise

    def prepare_scope(self, batch_schema: pa.Schema):
        inner = getattr(self._sink, "prepare_scope", None)
        if inner is None:
            raise AttributeError("wrapped sink does not expose prepare_scope")
        schema = _published_schema(batch_schema) if SOURCE_ID_COLUMN in batch_schema.names else batch_schema
        scope = inner(schema)
        generation = getattr(scope, "generation", None)
        if generation is not None:
            self._accept_generation(generation)
        return scope

    def write_flush_deadline(self) -> tuple[float, float] | None:
        inner = getattr(self._sink, "write_flush_deadline", None)
        if inner is None:
            return None
        budget_s, attempt_s = inner()
        return budget_s, attempt_s + self._receipt_lookup_timeout_s

    def reset_caches(self) -> None:
        self._sink.reset_caches()

    def close(self) -> None:
        self._sink.close()

    def __getattr__(self, name: str):
        return getattr(self._sink, name)
