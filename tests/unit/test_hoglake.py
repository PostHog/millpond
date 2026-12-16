"""Unit tests for millpond/hoglake.py — the HoglakeSink.

Everything here runs against a mocked pyhoglake client layer; the real
server round-trips live in tests/integration/test_hoglake_integration.py.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyhoglake import (
    AlreadyExistsError,
    Column,
    CommitConflictError,
    DdlSinceReadSnapshotError,
    ExpiredError,
    HoglakeError,
    IdlessFilesPresentError,
    IncarnationChangedError,
    MalformedResponseError,
    NotFoundError,
    ObjectPrefixViolationError,
    PartitionField,
    PartitionSpec,
    ReadSnapshotExpiredError,
    UnsupportedTypeError,
    ValidationError,
)
from pyhoglake.auth import BearerToken
from pyhoglake.models import SortField, SortSpec

from millpond import hoglake, staged
from millpond.arrow_converter import coerce_typed_columns

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _cfg(**overrides) -> MagicMock:
    cfg = MagicMock()
    cfg.destination = "hoglake"
    cfg.hoglake_url = "http://localhost:28080"
    cfg.hoglake_catalog = "millpond"
    cfg.hoglake_namespace = "analytics"
    cfg.hoglake_table = "events"
    cfg.hoglake_data_path = None
    cfg.hoglake_s3_endpoint = "http://localhost:29000"
    cfg.hoglake_s3_access_key = "ak"
    cfg.hoglake_s3_secret_key = "sk"
    cfg.hoglake_s3_region = "us-east-1"
    cfg.hoglake_partition_by = None
    cfg.hoglake_max_retry_count = 8
    cfg.hoglake_request_timeout_s = 30.0
    cfg.hoglake_compression = "zstd"
    cfg.hoglake_compression_level = 3
    cfg.hoglake_deferred_stats = True
    # config.load()'s default: no catalog credential configured, so the
    # client is built with auth=None. The auth tests override these.
    cfg.hoglake_auth_token_url = None
    cfg.hoglake_auth_client_id = None
    cfg.hoglake_auth_client_secret = None
    cfg.hoglake_auth_audience = None
    cfg.hoglake_auth_token = None
    cfg.hoglake_auth_token_file = None
    cfg.hoglake_auth_source = "none"
    # config.load()'s default; a MagicMock here would be refused by the
    # constructor guard (and would reach pyhoglake as `variant_on_invalid`).
    cfg.hoglake_variant_on_invalid = "null"
    # config.load()'s default too: a MagicMock is truthy and would let a
    # python-codec process construct a sink the loader refuses.
    cfg.hoglake_allow_python_variant_codec = False
    cfg.sort_by = None
    cfg.typed_columns = None
    cfg.topic = "events_json"
    cfg.ordinal = 0
    cfg.table_label = "events"
    # A real string: the sink reads it once at construction and writes it
    # into every commit message, and a MagicMock would put its repr there.
    cfg.service_version = "1.2.3"
    for k, v in overrides.items():
        setattr(cfg, k, v)
    return cfg


def _col(name, type_, field_id, ordinal, **kw) -> Column:
    return Column(name=name, type=type_, field_id=field_id, ordinal=ordinal, **kw)


TABLE_UUID = "0e0b6c8e-0000-0000-0000-000000000001"


@dataclass
class _FakeInfo:
    """The TableInfo surface the sink reads. A MagicMock is wrong here:
    `info.partition_spec` on a MagicMock is a truthy Mock, so a test
    could never tell an unpartitioned table from a partitioned one — and
    telling those apart is the whole point of the reconciliation path.
    Same for `table_uuid`: the incarnation is half of the idempotency
    key, and a Mock would compare unequal to itself across calls."""

    columns: tuple
    partition_spec: PartitionSpec | None = None
    sort_spec: SortSpec | None = None
    namespace: str = "analytics"
    name: str = "events"
    table_uuid: str = TABLE_UUID
    # The object-prefix layout (`set_object_prefix_field`): None while the
    # option is off, as every real TableInfo (pyhoglake >= 1.4.8) reports
    # it. A fake without the field is an AttributeError on every resolve.
    object_prefix_field: str | None = None


def _wire_info(table, state):
    """Make `table.info` answer the live state AND refuse a read that
    asks for the live totals.

    The sink has never read a total, and the scan that produces one is a
    count plus two sums over every live file row of the table — ~15M on
    prod-us, which is the whole cost of the call. The enforcement is
    here, per call, rather than only in an after-the-fact loop over
    `call_args_list`: a loop asserts what the calls looked like in the
    one test that checks them, while this asserts it at every call site
    in every test, so a mutation that drops `totals=False` from ONE of
    the four (`_table_info`, `_declare_specs`'s conflict path,
    `_add_column`, `_promote_column`) fails in the test that exercises
    that site.

    Tests that need `info` to answer differently over time replace this
    side_effect with their own; `_info_sequence` keeps the totals guard
    for them.
    """
    table.info.side_effect = _guarded_info(lambda: state)


def _guarded_info(answer):
    """An `info` stand-in that asserts `totals=False` and then defers to
    `answer()` for the TableInfo to return."""

    def info(*args, **kwargs):
        assert kwargs.get("totals") is False, (
            f"table.info() called with totals={kwargs.get('totals')!r}: every read on the writer "
            "path must pass totals=False (the live-totals scan is the whole cost of the call)"
        )
        return answer()

    return info


def _set_info(table, info):
    """Point `table.info` at a new TableInfo, keeping the totals guard.

    Assigning `table.info.return_value` does NOT work: `_wire_info`
    installs a `side_effect`, which Mock consults first, so the
    assignment would be silently ignored and the test would keep seeing
    the original state. (It was, for three tests, until the guard went
    in.) Go through here.
    """
    table.info.side_effect = _guarded_info(lambda: info)


def _set_info_sequence(table, infos):
    """`table.info` answers each of `infos` in turn and then repeats the
    last, keeping the totals guard.

    For the concurrent-DDL paths, where the POINT is that two reads of
    the same table disagree: the resolve sees the shape before another
    writer's alter and the post-409 re-resolve sees it after. A single
    `_set_info` cannot express that, and using one made
    `test_conflict_on_add_reresolves_and_proceeds` vacuous for as long
    as it existed — the pre-set shape already contained the column, so
    no add was ever attempted and the 409 handler it was named for never
    ran.
    """
    remaining = list(infos)
    assert remaining, "need at least one info"

    def answer():
        return remaining.pop(0) if len(remaining) > 1 else remaining[0]

    table.info.side_effect = _guarded_info(answer)


def _wire_dynamic_alter(table, state: _FakeInfo):
    """Make the mock table's alter() behave like the real server: apply
    the ops to the live table state and return the post-alter info,
    exactly as pyhoglake's Table.alter does (one atomic DDL commit)."""

    def do_alter(ops_list, *, author=None, message=None):
        cols = list(state.columns)
        for op in ops_list:
            if op.op == "add_column":
                c = op.body["column"]
                cols.append(_col(c["name"], c["type"], 100 + len(cols), len(cols) + 1))
            elif op.op == "promote_column":
                cols = [
                    _col(x.name, op.body["to"], x.field_id, x.ordinal) if x.name == op.body["name"] else x for x in cols
                ]
            elif op.op == "set_partition_spec":
                fields = tuple(
                    PartitionField(f["source_field_id"], f["transform"], f.get("transform_param"))
                    for f in op.body["fields"]
                )
                state.partition_spec = PartitionSpec(spec_id=1, fields=fields) if fields else None
            elif op.op == "set_sort_order":
                fields = tuple(
                    SortField(f["source_field_id"], f["direction"], f["null_order"]) for f in op.body["sort_fields"]
                )
                state.sort_spec = SortSpec(sort_id=1, fields=fields) if fields else None
        state.columns = tuple(cols)
        table.columns = state.columns
        return state

    table.alter.side_effect = do_alter


# The groups the sink handed to `prepare_append_tables`, newest flush
# last — (partition_values, pa.Table) pairs, in the order the fanout
# produced them. The sink no longer writes parquet to disk at all: it
# encodes each already-partitioned Arrow table in pyhoglake, so the batch
# that lands in the lake is the one that reaches `prepare_append_tables`,
# which is what these tests assert on. `_PREPARED_GROUPS` keeps every
# group of every flush; `_WRITTEN` is the flattened table list the
# `_published` helper reads.
_PREPARED_GROUPS: list[list[tuple[tuple[str | None, ...] | None, pa.Table]]] = []
_WRITTEN: list[pa.Table] = []


@pytest.fixture(autouse=True)
def _mock_namespace_handles(monkeypatch):
    """Route the sink's request-free namespace handle through the mocked
    `catalog.namespace`, which is what every stack below wires.

    The sink builds `pyhoglake.Namespace(catalog, name)` directly, so the
    table GET is its first request (`_namespace_handle`): an append-only
    table token may not list namespaces, which `Catalog.namespace()`
    does. A real `Namespace` over a MagicMock catalog cannot resolve a
    table, so here the handle is the mock's, and a test that makes
    `catalog.namespace` raise NotFoundError still models a missing
    namespace. `TestAppendOnlyTableToken` runs the real handle against a
    real client over an emulated route allowlist."""
    monkeypatch.setattr(hoglake, "_namespace_handle", lambda catalog, name: catalog.namespace(name))


@pytest.fixture(autouse=True)
def _capture_parquet():
    """Reset the per-test capture of what the sink prepared.

    Nothing is monkeypatched any more — the capture happens in
    `_wire_prepared_commit`'s stand-in for `prepare_append_tables`, which
    is where the Arrow tables now arrive. The fixture stays autouse so a
    test that reads `_published()` cannot see the previous test's
    groups."""
    _PREPARED_GROUPS.clear()
    _WRITTEN.clear()
    return _WRITTEN


def _flush_key_for(sink, offsets, table_uuid=TABLE_UUID) -> str:
    """The idempotency key this sink would mint for (incarnation,
    offsets). Module-level because two classes need it."""
    return sink._flush_key(table_uuid, offsets)


def _orphans(mock_metrics) -> list[tuple[str, int]]:
    """Every orphan increment booked on a patched metrics module, as
    (reason, count) in call order.

    The counter is labeled now, so `.inc` lives on the child
    `.labels(...)` returns — one shared mock whatever the label value, so
    the reasons and the counts have to be paired by index. That is sound
    here because `_count_orphans` is the only writer and it labels
    immediately before it increments; this helper asserts the two lists
    are the same length so a future call site that breaks the pairing
    fails loudly instead of reporting a wrong reason.

    Asserting on the pair rather than the count alone is the point: the
    reason label is what tells a routine shutdown orphan from a re-spec
    refusing every flush, and an unasserted label is a label that drifts.
    """
    metric = mock_metrics.hoglake_orphaned_files_total
    reasons = [call.kwargs["reason"] for call in metric.labels.call_args_list]
    counts = [call.args[0] for call in metric.labels.return_value.inc.call_args_list]
    assert len(reasons) == len(counts), (
        f"{len(reasons)} labels() call(s) against {len(counts)} inc() call(s): "
        "something increments the orphan counter without labeling it, or vice versa"
    )
    return list(zip(reasons, counts, strict=True))


def _published(_table=None) -> pa.Table:
    """The (single) batch the last flush prepared for upload."""
    assert _WRITTEN, "nothing was written"
    return _WRITTEN[-1]


def _groups() -> list[tuple[tuple[str | None, ...] | None, pa.Table]]:
    """The (partition_values, table) groups of the last flush."""
    assert _PREPARED_GROUPS, "nothing was prepared"
    return _PREPARED_GROUPS[-1]


def _real_encode(group: pa.Table) -> pa.Table:
    """`group` through a real parquet round trip, the way pyhoglake's
    `_encode_group` does it (buffer, not a temp file).

    The mock `prepare_append_tables` below never serializes, so a test
    that cares about the FILE — the cast, the logical annotations, the
    column order the footer carries — has to encode one itself. This is
    the same two calls pyhoglake makes (`pq.write_table` into a
    `BufferOutputStream`, then read the footer back), so what it proves
    is what the destination would be sent."""
    sink = pa.BufferOutputStream()
    pq.write_table(group, sink)
    return pq.ParquetFile(pa.BufferReader(sink.getvalue()))


def _wire_prepared_commit(table, catalog):
    """Mock the prepared-append handshake: prepare_append_tables captures
    the Arrow groups and returns a commit request naming one file per
    group, and Catalog.commit_prepared publishes it."""

    def prepare(groups, *, idempotency_key, expected_table_uuid=None, **kwargs):
        # pyhoglake pins the guard to the incarnation the CALLER names
        # (`expected = expected_table_uuid or self.table_uuid`) and then
        # fast-fails, BEFORE the first upload, when the name now binds to
        # a different table (`Table._check_incarnation`). `table_uuid` on
        # the mock stands for what the name resolves to now, exactly as
        # `self._info.table_uuid` does after a refresh.
        expected = expected_table_uuid or table.table_uuid
        if expected != table.table_uuid:
            raise IncarnationChangedError(
                f"table was recreated: expected table_uuid {expected}, name now resolves to {table.table_uuid}"
            )
        # The real method REQUIRES each group's schema to be the
        # destination's, field ids included, and checks it on the encoded
        # footer. Assert the half a mock can assert — that the field ids
        # are on the schema the sink handed over — so a sink that stopped
        # casting to `columns_to_arrow_schema(info.columns)` fails here
        # rather than in the live suite.
        for part, _values in groups:
            for field in part.schema:
                assert field.metadata and b"PARQUET:field_id" in field.metadata, (
                    f"group schema field {field.name!r} carries no PARQUET:field_id"
                )
        _PREPARED_GROUPS.append([(values, part) for part, values in groups])
        _WRITTEN.extend(part for part, _values in groups)
        return {
            "idempotency_key": idempotency_key,
            "read_snapshot": 41,
            "appends": [
                {
                    "namespace": "analytics",
                    "table": "events",
                    "expected_table_uuid": expected,
                    "files": [
                        # `list(values)`, as the real `prepare_append_tables`
                        # writes it (and omitted entirely for an
                        # unpartitioned table, which is what `values is
                        # None` means here).
                        #
                        # `record_count` is on every real registration too
                        # — pyhoglake reads it off the group's own parquet
                        # footer and the server's tail read needs it — and
                        # it is what the fanout metric's rows-per-object
                        # series is observed from. A mock that omitted it
                        # would let that series silently collapse to
                        # nothing.
                        {
                            "path": f"s3://bucket/lake/{idempotency_key}/{i}.parquet",
                            "record_count": part.num_rows,
                            **({} if values is None else {"partition_values": list(values)}),
                        }
                        for i, (part, values) in enumerate(groups)
                    ],
                }
            ],
        }

    table.prepare_append_tables.side_effect = prepare
    catalog.commit_prepared.return_value = MagicMock(snapshot_id=7, schema_version=1)


def _mock_stack(columns, partition_spec=None, sort_spec=None):
    """(client, catalog, ns, table) MagicMocks wired the way pyhoglake
    resolves them. `columns` is the live table schema."""
    client = MagicMock()
    client._request.side_effect = NotFoundError("no receipt", status_code=404)
    catalog = MagicMock()
    ns = MagicMock()
    table = MagicMock()
    state = _FakeInfo(columns=tuple(columns), partition_spec=partition_spec, sort_spec=sort_spec)
    table.columns = state.columns
    table.table_uuid = state.table_uuid
    _wire_info(table, state)
    table.state = state
    _wire_dynamic_alter(table, state)
    client.catalog.return_value = catalog
    # The catalog's snapshot retention, which is what the sink's cached
    # shape derives its TTL from (`_live_info_ttl_s` = retention/4, half
    # pyhoglake's own threshold). A real number, not a Mock: the sink
    # falls back to an assumed retention for anything unusable, and a
    # test driving the TTL against the fallback would be testing a
    # number no deployment has.
    catalog._retention_seconds.return_value = 3600.0
    # A real string, because the startup credential probe derives the
    # object-store prefix from it: a MagicMock data_path would let a
    # probe that never formed a usable path still look healthy.
    catalog.data_path = "s3://bucket/lake/"
    catalog.namespace.return_value = ns
    ns.table.return_value = table
    ns.create_table.return_value = table
    ns._catalog._client._request.side_effect = lambda method, path, **kwargs: {"table_uuid": ns.table().table_uuid}
    _wire_prepared_commit(table, catalog)
    return client, catalog, ns, table


_EVENTS_COLUMNS = [
    _col("uuid", "string", 1, 1),
    _col("event", "string", 2, 2),
    _col("team_id", "long", 3, 3),
    _col("properties", "string", 4, 4),
    _col("_inserted_at", "timestamptz", 5, 5),
]


def _sink(cfg=None, columns=_EVENTS_COLUMNS, partition_spec=None, sort_spec=None):
    cfg = cfg or _cfg()
    client, catalog, ns, table = _mock_stack(columns, partition_spec, sort_spec)
    with patch("millpond.hoglake.HoglakeClient", return_value=client):
        s = hoglake.HoglakeSink(cfg)
    return s, client, catalog, ns, table


def _spec(*fields) -> PartitionSpec:
    """PartitionSpec from (column_name, transform[, param]) triples,
    resolved against _EVENTS_COLUMNS field ids."""
    fid = {c.name: c.field_id for c in _EVENTS_COLUMNS}
    return PartitionSpec(
        spec_id=1,
        fields=tuple(PartitionField(fid[f[0]], f[1], f[2] if len(f) > 2 else None) for f in fields),
    )


def _sort(*names) -> SortSpec:
    fid = {c.name: c.field_id for c in _EVENTS_COLUMNS}
    return SortSpec(sort_id=1, fields=tuple(SortField(fid[n], "asc", "nulls_last") for n in names))


def _batch(**cols) -> pa.Table:
    return pa.table(cols) if cols else pa.table({"uuid": ["a"], "event": ["e"], "team_id": [1], "properties": ["{}"]})


# The shape pyhoglake really builds: `{data_path}/data/{ns}/{table}/
# {idempotency_key}/{uuid4}-{index}.parquet`. The uuid4 in every name is
# why the prefix is not sweepable — a retry under the SAME key lands new
# names beside these.
_URI_BASE = "s3://bucket/lake/data/analytics/events/9a1f0f0e-0000-0000-0000-00000000dead"


def _stamped(exc: BaseException, count: int, uris: tuple[str, ...] | None = None) -> BaseException:
    """An exception as pyhoglake>=1.1.1 hands it back from
    `prepare_append_tables`: `uploaded_files` is how many uploads CLOSED
    cleanly and `uploaded_uris` names exactly those, in order. A refusal
    raised before the first upload carries 0 / ()."""
    exc.uploaded_files = count
    exc.uploaded_uris = uris if uris is not None else tuple(f"{_URI_BASE}/u{i}-{i}.parquet" for i in range(count))
    assert len(exc.uploaded_uris) == count, "pyhoglake keeps these two consistent; so must the fake"
    return exc


def _rows(n: int) -> pa.Table:
    """An n-row events batch."""
    return pa.table({"uuid": [f"u{i}" for i in range(n)], "team_id": list(range(n))})


# ---------------------------------------------------------------------------
# Constructor guards
# ---------------------------------------------------------------------------


class TestHoglakeSinkInit:
    @pytest.mark.parametrize(
        "missing_field",
        [
            "hoglake_url",
            "hoglake_catalog",
            "hoglake_namespace",
            "hoglake_table",
        ],
    )
    def test_missing_required_field_raises_runtimeerror(self, missing_field):
        cfg = _cfg(**{missing_field: None})
        with pytest.raises(RuntimeError, match=missing_field):
            with patch("millpond.hoglake.HoglakeClient"):
                hoglake.HoglakeSink(cfg)

    def test_both_s3_keys_absent_is_accepted(self):
        # The Kubernetes shape: pyhoglake passes no key to pyarrow, so
        # the AWS SDK resolves the ServiceAccount's web-identity token.
        cfg = _cfg(hoglake_s3_access_key=None, hoglake_s3_secret_key=None)
        client, *_ = _mock_stack(_EVENTS_COLUMNS)
        with patch("millpond.hoglake.HoglakeClient", return_value=client) as mock_client:
            hoglake.HoglakeSink(cfg)
        s3 = mock_client.call_args.kwargs["s3"]
        assert s3.access_key is None
        assert s3.secret_key is None
        # Endpoint and region are independent of the credential source.
        assert s3.endpoint_override == "http://localhost:29000"
        assert s3.region == "us-east-1"

    @pytest.mark.parametrize("present", ["hoglake_s3_access_key", "hoglake_s3_secret_key"])
    def test_one_s3_key_without_the_other_raises_naming_both(self, present):
        # pyarrow refuses half a pair itself — `S3FileSystem(access_key=...)`
        # with no secret raises ValueError — so this guard is not about
        # preventing a silent fallback. It is about WHERE and HOW: here,
        # in the constructor, naming both config fields, rather than as
        # a pyarrow ValueError raised from inside pyhoglake that names
        # neither.
        cfg = _cfg(**{f: None for f in ("hoglake_s3_access_key", "hoglake_s3_secret_key") if f != present})
        with pytest.raises(hoglake.HoglakeSinkError) as excinfo:
            with patch("millpond.hoglake.HoglakeClient"):
                hoglake.HoglakeSink(cfg)
        message = str(excinfo.value)
        assert "hoglake_s3_access_key" in message
        assert "hoglake_s3_secret_key" in message

    def test_runtimeerror_survives_python_optimize(self):
        # `python -O` strips asserts; verify the guard is an explicit raise
        # by checking the constructor source doesn't use `assert`.
        import inspect

        src = inspect.getsource(hoglake.HoglakeSink.__init__)
        assert "assert " not in src

    def test_client_constructed_with_s3_config(self):
        cfg = _cfg()
        with patch("millpond.hoglake.HoglakeClient") as mock_client:
            hoglake.HoglakeSink(cfg)
        _, kwargs = mock_client.call_args
        s3 = kwargs["s3"]
        assert mock_client.call_args.args[0] == "http://localhost:28080"
        assert s3.access_key == "ak"
        assert s3.secret_key == "sk"
        assert s3.endpoint_override == "http://localhost:29000"
        assert s3.region == "us-east-1"


class TestStartupCredentialProbe:
    """One authenticated object-store call at construction.

    pyarrow resolves credentials lazily, so without this a role that
    cannot write the bucket shows up as an S3 403 on the FIRST FLUSH —
    after the pod passed its probes, took its partitions and built lag.
    The probe is a zero-byte PUT because that is the grant the sink
    actually needs; a LIST would prove a permission the IAM role is not
    even meant to carry, and (with `allow_not_found`) would read a
    missing bucket as an empty prefix."""

    def _fs(self, client):
        return client._filesystem.return_value

    def _stream(self, client):
        return self._fs(client).open_output_stream.return_value.__enter__.return_value

    def test_probe_puts_the_marker_object_under_the_data_path(self):
        _, client, *_ = _sink()
        key = self._fs(client).open_output_stream.call_args.args[0]
        # Bucket-relative, exactly as pyhoglake's own uploader passes it.
        assert key == "bucket/lake/_millpond/probe"

    def test_the_marker_key_is_the_same_with_or_without_a_trailing_slash(self):
        # The data path comes off the catalog row, and hoglake stores it
        # as the operator typed it. One marker per data path, not two.
        for data_path in ("s3://bucket/lake/", "s3://bucket/lake"):
            client, catalog, *_ = _mock_stack(_EVENTS_COLUMNS)
            catalog.data_path = data_path
            with patch("millpond.hoglake.HoglakeClient", return_value=client):
                hoglake.HoglakeSink(_cfg())
            assert self._fs(client).open_output_stream.call_args.args[0] == "bucket/lake/_millpond/probe"

    def test_the_marker_is_zero_bytes(self):
        # Nothing is written into the stream: the upload itself is the
        # whole question, and an empty object is the cheapest thing to
        # leave behind (overwritten on every boot, so at most one per
        # path).
        _, client, *_ = _sink()
        self._stream(client).write.assert_not_called()

    def test_the_stream_is_closed_by_the_context_manager(self):
        # pyarrow only sends the upload on close, so a probe that opened
        # the stream and dropped it would prove nothing — and would still
        # pass every other assertion here, because CPython's refcount
        # closes it a moment later. The `with` is the contract.
        _, client, *_ = _sink()
        assert self._fs(client).open_output_stream.return_value.__exit__.called

    def test_probe_runs_exactly_once_at_construction_and_never_on_write(self):
        s, client, _catalog, _ns, _table = _sink()
        fs = self._fs(client)
        assert fs.open_output_stream.call_count == 1
        s.write(_batch())
        s.write(_batch())
        assert fs.open_output_stream.call_count == 1

    def _refusing_sink(self, error_text, **cfg_overrides):
        client, *_ = _mock_stack(_EVENTS_COLUMNS)
        client._filesystem.return_value.open_output_stream.side_effect = OSError(error_text)
        with pytest.raises(hoglake.HoglakeSinkError) as excinfo:
            with patch("millpond.hoglake.HoglakeClient", return_value=client):
                hoglake.HoglakeSink(_cfg(**cfg_overrides))
        return excinfo.value

    def test_access_denied_names_the_marker_path_the_catalog_and_the_static_keys(self):
        e = self._refusing_sink("When creating key 'lake/_millpond/probe' in bucket 'bucket': AWS Error ACCESS_DENIED")
        message = str(e)
        assert "s3://bucket/lake/_millpond/probe" in message
        assert "'millpond'" in message  # the catalog
        assert "static HOGLAKE_S3_* keys" in message
        # The SDK's own text, verbatim: it is the only thing that
        # distinguishes one 403 from another.
        assert "AWS Error ACCESS_DENIED" in message
        # ... and the grant that would fix it, which is NOT ListBucket.
        assert "s3:PutObject" in message
        assert "s3:AbortMultipartUpload" in message
        assert "ListBucket" not in message

    def test_access_denied_names_the_default_credential_chain_without_keys(self):
        # The message has to say WHICH credential source was in use:
        # under IRSA the fix is a role/policy change, not a Secret.
        e = self._refusing_sink(
            "AWS Error ACCESS_DENIED",
            hoglake_s3_access_key=None,
            hoglake_s3_secret_key=None,
        )
        assert "the AWS default credential chain (IRSA in Kubernetes)" in str(e)

    def test_a_missing_bucket_is_named_as_such(self):
        # The case a LIST with allow_not_found could never catch: a typo
        # in HOGLAKE_DATA_PATH's bucket read back as an empty prefix,
        # and the catalog row has already frozen the bad path.
        e = self._refusing_sink("When creating key '...' in bucket 'bukcet': AWS Error NO_SUCH_BUCKET: NoSuchBucket")
        message = str(e)
        assert "bucket" in message.lower()
        assert "HOGLAKE_DATA_PATH" in message

    @pytest.mark.parametrize("sdk_text", ["AuthorizationHeaderMalformed", "PermanentRedirect"])
    def test_a_region_mismatch_points_at_the_region_settings(self, sdk_text):
        # Signed for the wrong region: the SDK says so in two different
        # ways depending on the operation, and neither says "region" in
        # a way an operator can act on.
        e = self._refusing_sink(f"AWS Error UNKNOWN: {sdk_text}")
        message = str(e)
        assert "HOGLAKE_S3_REGION" in message
        assert "AWS_REGION" in message

    @pytest.mark.parametrize("sdk_text", ["INVALID_ACCESS_KEY_ID", "SIGNATURE_DOES_NOT_MATCH"])
    def test_rejected_credentials_point_at_the_static_keys(self, sdk_text):
        # S3 refusing the key id or the signature is not a policy
        # problem: the material itself is wrong (stale Secret, wrong
        # account, truncated value), and under static keys that is the
        # only thing it can be.
        e = self._refusing_sink(f"AWS Error {sdk_text}: rejected")
        message = str(e)
        # The hint, not just the credential-source phrase the message
        # always carries — and it says why this branch is static-only.
        assert "the static HOGLAKE_S3_* keys are wrong" in message
        assert "only reachable with static keys" in message
        # Not the generic grant advice: the policy is not the problem.
        assert "bucket policy" not in message

    def test_probe_failure_is_permanent(self):
        # Not retryable: a missing grant does not heal by waiting, and
        # this fires at startup where there is no retry loop anyway.
        e = self._refusing_sink("AWS Error ACCESS_DENIED")
        assert e.retryable is False
        assert hoglake.is_retryable(e) is False

    def test_a_pyhoglake_without_a_filesystem_accessor_fails_loudly(self):
        # A security-relevant guard must not degrade to a warning on an
        # attribute rename: no probe means no proof, and no proof at
        # startup is the whole failure mode this exists to close.
        client, *_ = _mock_stack(_EVENTS_COLUMNS)
        del client._filesystem
        with pytest.raises(hoglake.HoglakeSinkError) as excinfo:
            with patch("millpond.hoglake.HoglakeClient", return_value=client):
                hoglake.HoglakeSink(_cfg())
        assert "no longer exposes the filesystem" in str(excinfo.value)
        assert excinfo.value.retryable is False

    @pytest.mark.parametrize(
        ("overrides", "expected"),
        [
            ({}, "static HOGLAKE_S3_* keys"),
            (
                {"hoglake_s3_access_key": None, "hoglake_s3_secret_key": None},
                "the AWS default credential chain (IRSA in Kubernetes)",
            ),
        ],
    )
    def test_startup_logs_the_credential_source_and_the_probe_outcome(self, overrides, expected, caplog):
        with caplog.at_level(logging.INFO, logger="millpond.hoglake"):
            _sink(_cfg(**overrides))
        messages = [r.getMessage() for r in caplog.records]
        # ONE line, carrying the source and the fact that the probe
        # passed against this path.
        matching = [m for m in messages if expected in m]
        assert len(matching) == 1
        assert "s3://bucket/lake/_millpond/probe" in matching[0]
        # The SOURCE, never the material: `ak`/`sk` are the fixture's
        # key values, and a log line is the easiest place to leak one.
        assert not re.search(r"\b(ak|sk)\b", " ".join(messages))


# ---------------------------------------------------------------------------
# Error classification
# ---------------------------------------------------------------------------


class TestIsRetryable:
    """Every exception here is built in the SHAPE pyhoglake actually
    produces. The client raises server errors through `_raise`, which
    always passes `status_code=` — a statusless instance is only ever
    the client-side variant, and the two classify differently, so a test
    that constructs the convenient one proves nothing about production."""

    @pytest.mark.parametrize(
        "exc",
        [
            CommitConflictError("commit conflict", status_code=409),  # OCC — retry on a fresh baseline
            NotFoundError("not found", status_code=404),  # table dropped; re-ensure after reset
            # BOTH incarnation shapes. The server-raised one carries 409
            # plus the recreation marker (client.py maps it off the
            # CommitConflictError body); the client's own pre-flight
            # re-resolve raises it with no status at all.
            IncarnationChangedError(
                "table x was recreated: expected uuid ...",
                status_code=409,
                detail="the table was recreated",
            ),
            IncarnationChangedError("was recreated"),
            httpx.ConnectError("refused"),
            httpx.ReadTimeout("slow"),
            HoglakeError("commit_queue_timeout", status_code=503),  # admission backpressure
            HoglakeError("internal_error", status_code=500),
            HoglakeError("too many requests", status_code=429),
            HoglakeError("request timeout", status_code=408),
            HoglakeError("client-side failure"),  # no status: never reached the server
            OSError("S3 flake"),  # pyarrow S3 upload failures
            Exception("unknown"),  # genuinely unknown → assume transient
            # The one sink-raised stop a rebuilt flush really does clear.
            hoglake.HoglakeSinkError("partition spec changed", retryable=True),
        ],
    )
    def test_retryable(self, exc):
        assert hoglake.is_retryable(exc) is True

    @pytest.mark.parametrize(
        "exc",
        [
            ValidationError("validation", status_code=422),
            UnsupportedTypeError("no mapping"),
            AlreadyExistsError("already_exists", status_code=409),
            ExpiredError("expired", status_code=410),
            MalformedResponseError("TableInfo: missing field 'columns'"),
            HoglakeError("bad_request", status_code=400),
            # This sink's OWN refusals. Every one of them is a statement
            # about the config or the code; eight attempts and 91 seconds
            # of backoff cannot make any of them true.
            hoglake.HoglakeSinkError("live partition spec does not match HOGLAKE_PARTITION_BY"),
            ValueError("columns collide with Hoglake-reserved metadata column names"),
            KeyError('Field "col_w1_0" does not exist in schema'),
            TypeError("not a schema"),
        ],
    )
    def test_not_retryable(self, exc):
        assert hoglake.is_retryable(exc) is False

    def test_sink_refusals_are_the_sinks_own_type(self):
        """Every safety stop in this module must be classifiable. A plain
        RuntimeError from here would be read as "unknown, assume
        transient" — which is how the loudest stops became the slowest."""
        import inspect
        import re

        src = inspect.getsource(hoglake)
        stray = re.findall(r"raise RuntimeError", src)
        assert not stray, "sink-raised refusals must be HoglakeSinkError so is_retryable can judge them"

    @pytest.mark.parametrize(
        ("raiser", "kwargs"),
        [
            ("spec mismatch", {"hoglake_partition_by": (("team_id", "bucket", 16),)}),
        ],
    )
    def test_reconciliation_refusal_is_permanent(self, raiser, kwargs):
        # End to end through write(): the refusal main.py sees must be
        # classified permanent, so the pod crashes with the message
        # instead of after the ladder.
        s, client, catalog, ns, table = _sink(_cfg(**kwargs), partition_spec=_spec(("team_id", "identity")))
        with pytest.raises(RuntimeError) as caught:
            s.write(_batch())
        assert hoglake.is_retryable(caught.value) is False

    def test_sink_exposes_the_classifier_to_the_retry_loop(self):
        # main._write_with_retry duck-types `is_retryable` off the sink;
        # an unwired classifier is a classifier that never runs.
        s, *_ = _sink()
        assert s.is_retryable(ValidationError("validation", status_code=422)) is False
        assert s.is_retryable(CommitConflictError("conflict", status_code=409)) is True


class TestRetryBudgetAndBackpressure:
    def test_budget_comes_from_config(self):
        s, *_ = _sink(_cfg(hoglake_max_retry_count=7))
        attempts, base = s.write_retry_budget()
        assert attempts == 7
        assert base > 0

    def test_client_built_with_the_configured_timeout(self):
        cfg = _cfg(hoglake_request_timeout_s=12.5)
        with patch("millpond.hoglake.HoglakeClient") as mock_client:
            hoglake.HoglakeSink(cfg)
        # Two clients: the write path's at the configured timeout, and the
        # shape peek's at its own short one (it runs on the consume
        # thread before every conversion).
        timeouts = [call.kwargs["timeout"] for call in mock_client.call_args_list]
        assert timeouts == [12.5, 12.5]
        # Both through one constructor, so auth/headers cannot diverge.
        assert mock_client.call_args_list[0].kwargs["s3"] == mock_client.call_args_list[1].kwargs["s3"]

    def test_retry_after_header_is_captured_and_consumed_once(self):
        # pyhoglake drops Retry-After entirely (it maps status codes and
        # nothing else), so the sink reads it off the response itself.
        s, *_ = _sink()
        s._note_response(httpx.Response(503, headers={"Retry-After": "1"}))
        assert s.retry_after_hint() == 1.0
        # One-shot: a hint from a past failure must not govern the next one.
        assert s.retry_after_hint() is None

    def test_retry_after_ignored_on_a_success(self):
        s, *_ = _sink()
        s._note_response(httpx.Response(200, headers={"Retry-After": "90"}))
        assert s.retry_after_hint() is None

    def test_unparseable_retry_after_is_ignored(self):
        s, *_ = _sink()
        s._note_response(httpx.Response(503, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}))
        assert s.retry_after_hint() is None

    def test_no_hint_without_a_header(self):
        s, *_ = _sink()
        s._note_response(httpx.Response(503))
        assert s.retry_after_hint() is None

    def test_the_hook_is_installed_on_a_real_client(self):
        """Every other test in this class calls `_note_response` by hand,
        and the sink they build has a MagicMock client — on which the
        install (into `client._http.event_hooks`, a private attribute,
        behind a bare except) succeeds no matter what it does. So the
        one thing that can actually break — pyhoglake restructuring its
        transport — was the one thing nothing checked."""
        from pyhoglake import HoglakeClient

        real = HoglakeClient("http://127.0.0.1:28080")
        real.catalog = MagicMock(return_value=MagicMock(data_path="s3://bucket/lake/"))
        # This client was built with no S3Config (the sink always passes
        # one), and the startup credential probe must not turn that into
        # a real object-store call from a unit test.
        real._filesystem = MagicMock()
        try:
            with patch("millpond.hoglake.HoglakeClient", return_value=real):
                s = hoglake.HoglakeSink(_cfg())
            assert s._note_response in real._http.event_hooks["response"]
            # And it works end to end through the transport's own hook
            # list, not just by being in it.
            for hook in real._http.event_hooks["response"]:
                hook(httpx.Response(503, headers={"Retry-After": "2"}))
            assert s.retry_after_hint() == 2.0
        finally:
            real.close()


# ---------------------------------------------------------------------------
# Schema mapping — every type millpond's converter can produce
# ---------------------------------------------------------------------------


class TestTableSchemaForBatch:
    def test_appends_inserted_at_timestamptz(self):
        out = hoglake.table_schema_for_batch(pa.schema([("uuid", pa.string())]))
        assert out.names == ["uuid", "_inserted_at"]
        assert out.field("_inserted_at").type == pa.timestamp("us", tz="UTC")

    @pytest.mark.parametrize(
        ("arrow_type", "hoglake_type"),
        [
            (pa.string(), "string"),  # VARCHAR columns (incl. flattened JSON)
            (pa.large_string(), "string"),
            (pa.int64(), "long"),  # _normalize_numeric_types pins ints to int64
            (pa.float64(), "double"),  # ... and floats to float64
            (pa.bool_(), "boolean"),
            (pa.timestamp("us", tz="UTC"), "timestamptz"),  # MILLPOND_TYPED_COLUMNS timestamptz
            (pa.uuid(), "uuid"),  # MILLPOND_TYPED_COLUMNS uuid
        ],
    )
    def test_millpond_types_map(self, arrow_type, hoglake_type):
        from pyhoglake.types import schema_to_column_defs

        out = hoglake.table_schema_for_batch(pa.schema([("c", arrow_type)]))
        defs = schema_to_column_defs(out)
        assert defs[0]["type"] == hoglake_type


class TestUuidColumnWireForm:
    """What a `uuid`-pinned column actually looks like in the file this sink
    uploads."""

    RAW = "018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"

    def _uuid_columns(self):
        return [
            _col("uuid", "uuid", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
        ]

    def _written(self):
        """The parquet file this flush's single group encodes to.

        The sink hands Arrow tables to `prepare_append_tables` now, so
        the file is produced HERE, by the same buffer round trip
        pyhoglake's `_encode_group` performs. What it proves is
        unchanged: the destination schema `_prepare` casts to is what
        decides the file's physical type and logical annotation."""
        s, client, catalog, ns, table = _sink(columns=self._uuid_columns())
        batch = coerce_typed_columns(
            pa.table({"uuid": [self.RAW], "event": ["e"], "team_id": [1]}),
            (("uuid", "uuid"),),
        )
        s.write(batch)
        return _real_encode(_published())

    def test_coerced_column_aligns_to_the_live_uuid_column(self):
        # No add_column, no promote: `pa.uuid()` already IS the live type,
        # and since pyhoglake 1.3.0 it is also the type the destination schema
        # names, so `_prepare`'s cast is a no-op rather than a downgrade.
        pf = self._written()
        assert pf.schema.column(0).name == "uuid"
        assert pf.schema.column(0).physical_type == "FIXED_LEN_BYTE_ARRAY"
        assert pf.schema.column(0).length == 16
        assert pf.read().column("uuid").to_pylist() == [uuid.UUID(self.RAW)]

    def test_uploaded_parquet_carries_the_uuid_logical_annotation(self):
        """The file carries the parquet `LogicalTypeAnnotation.uuidType()` an
        Iceberg reader binds a uuid column through — the Trino hoglake
        connector among them.

        It did not, until pyhoglake 1.3.0. `_prepare` casts the batch to
        `columns_to_arrow_schema(info.columns)`, and pyhoglake used to answer a
        `uuid` column with plain `pa.binary(16)` (`types.py`
        `coltype_to_arrow`), for which pyarrow stamps no logical type at all.
        Casting to `pa.uuid()` from the millpond side instead did produce the
        annotation and then had the file REFUSED, because the
        prepared-append path compared
        `parquet.schema_arrow.equals(columns_to_arrow_schema(...))` exactly —
        so the two spellings had to move together, which is what 1.3.0 did:
        `coltype_to_arrow("uuid")` returns `pa.uuid()` and append accepts
        either spelling. Nothing on this side changed; the pin did the work.
        """
        pf = self._written()
        assert pf.schema.column(0).logical_type.type == "UUID"
        assert pf.schema_arrow.field("uuid").type == pa.uuid()


class TestUuidAgainstStringColumn:
    """B1: pinning `uuid` on a table whose live column is `string`.

    This is the state every existing table is in — `events_raw` in dev today —
    because the column was created from unpinned string batches. Before the
    degradation arm, `_evolve_and_align` found no ("string", "uuid") promotion,
    left the column alone, and `_prepare`'s `.cast(target)` raised
    `ArrowInvalid: Invalid UTF8 payload` on every flush: offsets never commit,
    the restart re-consumes the same batch, the partition is wedged for good.
    """

    RAW = "018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"

    def _batch(self):
        return coerce_typed_columns(
            pa.table({"uuid": [self.RAW], "event": ["e"], "team_id": [1]}),
            (("uuid", "uuid"),),
        )

    def test_degrades_to_text_instead_of_wedging(self):
        # _EVENTS_COLUMNS types `uuid` as string — the unpinned-table shape.
        s, client, catalog, ns, table = _sink()
        assert s.write(self._batch()) == 1
        written = _published()
        assert written.schema.field("uuid").type == pa.string()
        assert written.column("uuid").to_pylist() == [self.RAW]
        # No DDL was attempted: string cannot be promoted to uuid.
        assert table.alter.call_count == 0

    @patch("millpond.hoglake.metrics")
    def test_degradation_is_metricked_and_logged_once(self, mock_metrics, caplog):
        s, client, catalog, ns, table = _sink()
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            s.write(self._batch())
            s.write(self._batch())
        mock_metrics.errors_total.labels.assert_any_call(type="schema")
        warnings = [r.message for r in caplog.records if "promotion" in r.message]
        assert len(warnings) == 1

    def test_nulls_survive_the_restringify(self):
        s, client, catalog, ns, table = _sink()
        batch = coerce_typed_columns(
            pa.table({"uuid": pa.array([self.RAW, None], pa.string()), "team_id": [1, 2]}),
            (("uuid", "uuid"),),
        )
        s.write(batch)
        assert _published().column("uuid").to_pylist() == [self.RAW, None]

    def test_live_uuid_column_is_not_restringified(self):
        # The control: when the table really is uuid-typed, nothing degrades.
        columns = [
            _col("uuid", "uuid", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.write(self._batch())
        assert _published().schema.field("uuid").type == pa.uuid()


class TestStringAgainstUuidColumn:
    """B1's mirror: a live `uuid` column and a plain `string` batch column.

    Two ways to land here, both ordinary: an operator removes `<col>:uuid`
    from MILLPOND_TYPED_COLUMNS as a rollback, or one pod on a mixed fleet has
    not picked the pin up yet and writes to a table another pod created with
    it. Before the rewrite arm this fell to `_prepare`'s cast and raised
    `ArrowInvalid: Failed casting from string to fixed_size_binary[16]`, which
    `is_retryable` correctly calls permanent — so it crashed on attempt 1 with
    the offsets uncommitted, every time.
    """

    RAW = "018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"
    OTHER = "5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"

    def _uuid_table(self):
        return [
            _col("uuid", "uuid", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
        ]

    def test_unpinned_string_batch_is_parsed_instead_of_crashing(self):
        s, client, catalog, ns, table = _sink(columns=self._uuid_table())
        assert s.write(pa.table({"uuid": [self.RAW], "event": ["e"], "team_id": [1]})) == 1
        written = _published()
        assert written.schema.field("uuid").type == pa.uuid()
        assert written.column("uuid").to_pylist() == [uuid.UUID(self.RAW)]
        assert table.alter.call_count == 0

    @patch("millpond.hoglake.metrics")
    def test_unparseable_text_is_nulled_and_metricked(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=self._uuid_table())
        s.write(pa.table({"uuid": [self.RAW, "not-a-uuid", None], "team_id": [1, 2, 3]}))
        assert _published().column("uuid").to_pylist() == [uuid.UUID(self.RAW), None, None]
        mock_metrics.errors_total.labels.assert_any_call(type="schema")
        mock_metrics.errors_total.labels.assert_any_call(type="column_coercion")

    def test_large_string_batch_column_is_parsed_too(self):
        s, client, catalog, ns, table = _sink(columns=self._uuid_table())
        s.write(pa.table({"uuid": pa.array([self.RAW], pa.large_string()), "team_id": [1]}))
        assert _published().column("uuid").to_pylist() == [uuid.UUID(self.RAW)]


class TestUuidRewriteShapes:
    """Shapes the rewrite has to survive that the single-column, single-chunk
    happy paths above do not exercise."""

    A = "018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"
    B = "5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"
    C = "ffffffff-ffff-4fff-bfff-ffffffffffff"

    def _string_table(self):
        # `uuid` and `person_id` both string-typed live: the pre-pin shape of
        # the real events table.
        return [
            _col("uuid", "string", 1, 1),
            _col("person_id", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("_inserted_at", "timestamptz", 4, 4),
        ]

    def _uuid_table(self):
        return [
            _col("uuid", "uuid", 1, 1),
            _col("person_id", "uuid", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("_inserted_at", "timestamptz", 4, 4),
        ]

    def _multichunk(self, values, type_):
        # What `pa.concat_tables` hands `_flush` when MILLPOND_SORT_BY is
        # unset: one chunk per consumed batch, never combined.
        half = len(values) // 2
        return pa.chunked_array([pa.array(values[:half], type_), pa.array(values[half:], type_)])

    def test_multichunk_two_columns_uuid_batch_to_string_table(self):
        s, client, catalog, ns, table = _sink(columns=self._string_table())
        text = [self.A, self.B, self.C, self.A]
        pins = (("uuid", "uuid"), ("person_id", "uuid"))
        # The production shape exactly: coercion runs per CONSUMED batch, and
        # `_flush`'s `pa.concat_tables` leaves one chunk per batch behind when
        # MILLPOND_SORT_BY is unset (a sort would combine them).
        batch = pa.concat_tables(
            [
                coerce_typed_columns(
                    pa.table(
                        {
                            "uuid": pa.array(text[i : i + 2], pa.string()),
                            "person_id": pa.array(list(reversed(text))[i : i + 2], pa.string()),
                            "team_id": pa.array([i, i + 1], pa.int64()),
                        }
                    ),
                    pins,
                )
                for i in (0, 2)
            ]
        )
        assert batch.column("uuid").num_chunks == 2
        s.write(batch)
        written = _published()
        # Every chunk and BOTH columns: a rewrite that stopped after the first
        # of either would pass a single-chunk single-column assertion.
        assert written.column("uuid").to_pylist() == text
        assert written.column("person_id").to_pylist() == list(reversed(text))

    def test_rewritten_column_is_the_uuid_extension_type(self):
        # NOT bare `fixed_size_binary(16)`: pyhoglake maps both to "uuid", so
        # the wrong one still appends — and then the column is the one thing
        # that cannot carry the parquet UUID annotation if pyhoglake ever
        # stops stripping it, and disagrees with what the coercer emits.
        s, client, catalog, ns, table = _sink(columns=self._uuid_table())
        batch = pa.table({"uuid": [self.A], "team_id": pa.array([1], pa.int64())})
        out = s._rewrite_column(batch, "uuid", "uuid", "string")
        assert out.schema.field("uuid").type == pa.uuid()
        assert out.column("uuid").combine_chunks().storage.to_pylist() == [uuid.UUID(self.A).bytes]

    @patch("millpond.hoglake.metrics")
    def test_both_directions_of_one_column_each_warn(self, mock_metrics, caplog):
        # The dedup key carries the DIRECTION: keyed on the name alone, a pod
        # that rolls the pin back after applying it would never report the
        # second mismatch.
        s, client, catalog, ns, table = _sink(columns=self._string_table())
        pinned = coerce_typed_columns(pa.table({"uuid": [self.A]}), (("uuid", "uuid"),))
        text = pa.table({"uuid": [self.A]})
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            s._rewrite_column(pinned, "uuid", "string", "uuid")
            s._rewrite_column(pinned, "uuid", "string", "uuid")
            s._rewrite_column(text, "uuid", "uuid", "string")
        messages = [r.message for r in caplog.records if "promotion" in r.message]
        assert len(messages) == 2
        # And each renders its own direction the right way round.
        assert "hoglake has no string->uuid promotion" in messages[0]
        assert "A real 'uuid' column needs the table created that way" in messages[0]
        assert "hoglake has no uuid->string promotion" in messages[1]
        assert "A real 'string' column needs the table created that way" in messages[1]

    def test_multichunk_two_columns_string_batch_to_uuid_table(self):
        s, client, catalog, ns, table = _sink(columns=self._uuid_table())
        text = [self.A, self.B, self.C, self.A]
        s.write(
            pa.table(
                {
                    "uuid": self._multichunk(text, pa.string()),
                    "person_id": self._multichunk(list(reversed(text)), pa.string()),
                    "team_id": pa.array([1, 2, 3, 4], pa.int64()),
                }
            )
        )
        written = _published()
        assert written.column("uuid").to_pylist() == [uuid.UUID(v) for v in text]
        assert written.column("person_id").to_pylist() == [uuid.UUID(v) for v in reversed(text)]

    def test_bare_fixed_size_binary_batch_against_a_string_column(self):
        # pyhoglake maps a bare `fixed_size_binary(16)` to "uuid" too, and that
        # array has no `.storage` — reading one unguarded raised AttributeError,
        # which `is_retryable` calls transient, so it burned the whole ladder
        # before the crash.
        s, client, catalog, ns, table = _sink(columns=self._string_table())
        s.write(
            pa.table(
                {
                    "uuid": pa.array([uuid.UUID(self.A).bytes], pa.binary(16)),
                    "team_id": pa.array([1], pa.int64()),
                }
            )
        )
        assert _published().column("uuid").to_pylist() == [self.A]

    def test_unknown_column_name_raises_rather_than_rewriting_the_last_one(self):
        # `get_field_index` answers -1 for a miss and `set_column(-1, ...)`
        # would silently rewrite the LAST column.
        s, client, catalog, ns, table = _sink(columns=self._string_table())
        batch = pa.table({"uuid": [self.A], "team_id": [1]})
        with pytest.raises(ValueError, match="not in the batch schema"):
            s._rewrite_column(batch, "absent", "string", "uuid")


class TestArrowErrorsAreNotRetryable:
    """A pyarrow failure is deterministic on the batch in hand: the same cast
    of the same bytes fails identically on every attempt, so the retry ladder
    is pure delay before the crash the operator needs to see."""

    @pytest.mark.parametrize(
        "exc",
        [
            pa.ArrowInvalid("Invalid UTF8 payload"),
            pa.ArrowTypeError("no kernel"),
            pa.ArrowNotImplementedError("Sorting not supported for type extension<arrow.uuid>"),
        ],
    )
    def test_arrow_errors_are_permanent(self, exc):
        assert hoglake.is_retryable(exc) is False


# ---------------------------------------------------------------------------
# write(): reserved collisions and column hygiene
# ---------------------------------------------------------------------------


class TestCompression:
    """The codec is always passed explicitly. pyhoglake's default is
    pyarrow's SNAPPY, so a sink that dropped these arguments would write
    ~4x larger objects with nothing failing."""

    @pytest.mark.parametrize(("codec", "level", "token"), [("zstd", 3, "zstd-3"), ("snappy", None, "snappy")])
    def test_the_configured_codec_reaches_prepare_and_the_message(self, codec, level, token):
        s, client, catalog, ns, table = _sink(_cfg(hoglake_compression=codec, hoglake_compression_level=level))
        assert s.write(pa.table({"uuid": ["a"], "event": ["e"]})) == 1
        kwargs = table.prepare_append_tables.call_args.kwargs
        assert kwargs["compression"] == codec
        assert kwargs["compression_level"] == level
        # The snapshot message names it, so a rollout is auditable from
        # the catalog without reading a footer.
        message = catalog.commit_prepared.call_args.args[0]["message"]
        assert f" codec={token} " in message.split("\n")[0]

    def test_codec_token(self):
        assert hoglake.codec_token("zstd", 3) == "zstd-3"
        assert hoglake.codec_token("snappy", None) == "snappy"
        assert hoglake.codec_token(None, None) == "default"


class TestDeferredStats:
    """`deferred_stats=` is always passed explicitly: pyhoglake's default
    is False (ship stats inline), so a sink that dropped the argument
    would silently put the per-file stats work back under the catalog's
    commit lock."""

    @pytest.mark.parametrize(("deferred", "token"), [(True, "deferred"), (False, "shipped")])
    def test_the_flag_reaches_prepare_and_the_message(self, deferred, token):
        s, client, catalog, ns, table = _sink(_cfg(hoglake_deferred_stats=deferred))
        assert s.write(pa.table({"uuid": ["a"], "event": ["e"]})) == 1
        assert table.prepare_append_tables.call_args.kwargs["deferred_stats"] is deferred
        summary = catalog.commit_prepared.call_args.args[0]["message"].split("\n")[0]
        assert f" codec=zstd-3 stats={token} " in summary

    def test_prepare_is_the_only_append_path(self):
        # Every pyhoglake append entry point other than the one that
        # carries the flag would ship stats inline with the flag on.
        s, client, catalog, ns, table = _sink()
        s.write(pa.table({"uuid": ["a"], "event": ["e"]}))
        table.prepare_append_tables.assert_called_once()
        import pyhoglake

        # Every append entry point the installed client has, so a new one
        # is covered without editing this list.
        others = [n for n in dir(pyhoglake.Table) if "append" in n and not n.startswith("_")]
        others.remove("prepare_append_tables")
        assert others, "pyhoglake.Table exposes no other append entry point to check"
        for other in others:
            getattr(table, other).assert_not_called()

    def test_the_mode_is_logged_at_startup(self, caplog):
        with caplog.at_level(logging.INFO, logger="millpond.hoglake"):
            _sink(_cfg(hoglake_deferred_stats=True))
            _sink(_cfg(hoglake_deferred_stats=False))
        assert "hoglake column stats: deferred (HOGLAKE_DEFERRED_STATS=true)" in caplog.text
        assert "hoglake column stats: shipped (HOGLAKE_DEFERRED_STATS=false)" in caplog.text

    def test_stats_token(self):
        assert hoglake.stats_token(True) == "deferred"
        assert hoglake.stats_token(False) == "shipped"
        assert hoglake.stats_token(None) == "shipped"


_IDLESS_DETAIL = (
    "cannot add column 'new_col': 3 live data file(s) without parquet field IDs "
    "may bind columns by name; rewrite or retire them first"
)


def _idless() -> IdlessFilesPresentError:
    return IdlessFilesPresentError("idless_files_present", status_code=409, detail=_IDLESS_DETAIL)


class TestIdlessFilesPresent:
    """`add_column` refused 409 `idless_files_present`: the table holds a
    live file proven to lack field ids (hoglake 1.4.6+). Retrying never
    clears it. The column must never be dropped for it: that would
    publish the batch without the column and commit the offsets over the
    lost values. The flush fails instead, permanently, on the first
    refusal."""

    OFFSETS = {("events_json", 3): (100, 102)}

    def _flush(self, s, *, sleeps=None):
        """Drive main._flush against the real sink with the clock and
        the sleeps stubbed; returns the kafka mock."""
        from millpond import main

        kafka = self.kafka = MagicMock()
        with (
            patch("millpond.main.time") as mock_time,
            patch("millpond.main.server"),
            patch("millpond.main.metrics") as main_metrics,
        ):
            mock_time.monotonic.return_value = 0.0
            try:
                main._flush(s, s._cfg, kafka, pa.table({"uuid": ["a"], "new_col": ["x"]}), 100, 1, self.OFFSETS, 1.0)
            finally:
                if sleeps is not None:
                    sleeps.extend(c.args[0] for c in mock_time.sleep.call_args_list)
                self.labels = [c.kwargs.get("type") for c in main_metrics.errors_total.labels.call_args_list]
        return kafka

    @staticmethod
    def _refuse_adds(table, times: int | None):
        """Refuse every add_column alter `times` times (None: forever),
        then defer to the dynamic alter."""
        applied = table.alter.side_effect
        state = {"left": times}

        def alter(ops_list, **attribution):
            if any(o.op == "add_column" for o in ops_list) and (state["left"] is None or state["left"] > 0):
                if state["left"] is not None:
                    state["left"] -= 1
                raise _idless()
            return applied(ops_list, **attribution)

        table.alter.side_effect = alter

    def _add_calls(self, table):
        return [c for c in table.alter.call_args_list if any(o.op == "add_column" for o in c.args[0])]

    @patch("millpond.hoglake.metrics")
    def test_the_write_fails_permanently_and_nothing_is_prepared(self, mock_metrics):
        s, *_, table = _sink()
        self._refuse_adds(table, None)
        with pytest.raises(hoglake.IdlessFilesLiveError) as excinfo:
            s.write(pa.table({"uuid": ["a"], "new_col": ["x"]}), kafka_offsets=(("events_json", 3, 100, 102),))
        assert s.is_retryable(excinfo.value) is False
        assert _IDLESS_DETAIL in str(excinfo.value)
        # The flush stopped at the alter: no encode, no upload, no commit.
        table.prepare_append_tables.assert_not_called()
        # Not booked as a schema degradation: nothing was degraded.
        for call in mock_metrics.errors_total.labels.call_args_list:
            assert call.kwargs.get("type") != "schema"

    @patch("millpond.hoglake.metrics")
    def test_the_refusal_is_logged_at_error_with_the_server_detail(self, mock_metrics, caplog):
        s, *_, table = _sink()
        self._refuse_adds(table, None)
        with (
            caplog.at_level(logging.WARNING, logger="millpond.hoglake"),
            pytest.raises(hoglake.IdlessFilesLiveError),
        ):
            s.write(pa.table({"uuid": ["a"], "new_col": ["x"]}))
        records = [r for r in caplog.records if "idless_files_present" in r.getMessage()]
        assert records and records[0].levelno == logging.ERROR
        assert _IDLESS_DETAIL in records[0].getMessage()

    @patch("millpond.hoglake.metrics")
    def test_the_flush_fails_on_the_first_refusal_without_committing_offsets(self, mock_metrics):
        # A retry budget of 6, and an alter that WOULD land on a second
        # attempt: the loop must not take it. The refusal is permanent.
        s, *_, table = _sink(_cfg(hoglake_max_retry_count=6))
        self._refuse_adds(table, 1)
        sleeps: list[float] = []
        with pytest.raises(hoglake.IdlessFilesLiveError):
            self._flush(s, sleeps=sleeps)
        # One alter, no backoff...
        assert len(self._add_calls(table)) == 1
        assert sleeps == []
        # ...counted once under its own type...
        assert self.labels == ["hoglake_idless_files_present"]
        # ...never degraded into a publication without the column...
        table.prepare_append_tables.assert_not_called()
        assert not _WRITTEN
        # ...and the offsets stay where they were: the restart re-consumes.
        self.kafka.commit.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_batched_add_is_not_split_into_per_column_drops(self, mock_metrics):
        # The batched alter's generic fallback re-issues per column, and
        # the per-column HoglakeError arm drops. The refusal must skip
        # both.
        s, *_, table = _sink()
        self._refuse_adds(table, None)
        with pytest.raises(hoglake.IdlessFilesLiveError):
            s.write(pa.table({"uuid": ["a"], "c1": ["x"], "c2": [1]}))
        assert len(self._add_calls(table)) == 1
        assert [o.body["column"]["name"] for o in self._add_calls(table)[0].args[0]] == ["c1", "c2"]
        table.prepare_append_tables.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_genuine_conflict_still_degrades(self, mock_metrics):
        # Unchanged: a CommitConflictError whose re-resolve does not show
        # the column is a lost DDL race, and the flush proceeds without it.
        s, *_, table = _sink()
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS)))
        assert s.write(pa.table({"uuid": ["a"], "new_col": ["x"]})) == 1
        assert "new_col" not in _published(table).column_names
        mock_metrics.errors_total.labels.assert_any_call(type="schema")

    def test_pyhoglake_maps_the_servers_409_code_to_the_caught_type(self):
        # The sink catches IdlessFilesPresentError by type; the mapping
        # from the wire code to that type is pyhoglake's. If it ever
        # stopped holding, the refusal would reach the generic 409
        # (CommitConflictError) arm, which degrades by dropping the column.
        import httpx
        from pyhoglake import HoglakeClient

        resp = httpx.Response(409, json={"error": "idless_files_present", "detail": _IDLESS_DETAIL})
        with pytest.raises(IdlessFilesPresentError) as excinfo:
            HoglakeClient._raise(resp, CommitConflictError)
        assert not isinstance(excinfo.value, CommitConflictError)
        assert excinfo.value.detail == _IDLESS_DETAIL

    def test_main_labels_the_attempt_by_the_sinks_type(self):
        from millpond.main import _classify_write_error

        exc = hoglake.IdlessFilesLiveError("refused")
        assert _classify_write_error(exc, "hoglake") == "hoglake_idless_files_present"


class TestReservedCollision:
    def test_inserted_at_collision_raises_before_any_table_work(self):
        s, client, catalog, ns, table = _sink()
        with pytest.raises(ValueError, match="Hoglake-reserved"):
            s.write(pa.table({"_inserted_at": ["x"], "uuid": ["a"]}))
        ns.table.assert_not_called()
        table.prepare_append_tables.assert_not_called()

    @pytest.mark.parametrize("name", ["year", "month", "day", "hour"])
    def test_hive_names_are_ordinary_columns_for_hoglake(self, name):
        # year/month/day/hour are load-bearing for DuckLake only (Hive
        # directory keys). Hoglake partitions by Iceberg-semantics
        # transforms and materializes no derived columns, so a payload
        # key with one of those names is an ordinary column — it must
        # land, not crash-loop the partition on a fatal ValueError.
        assert name not in hoglake.RESERVED_COLUMNS
        s, client, catalog, ns, table = _sink()
        assert s.write(pa.table({name: ["x"], "uuid": ["a"]})) == 1
        appended = _published(table)
        assert name in appended.column_names


class TestColumnHygiene:
    @patch("millpond.hoglake.metrics")
    def test_unsafe_field_name_dropped_with_metric(self, mock_metrics):
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a"], "bad-name": ["x"]}))
        appended = _published(table)
        assert "bad-name" not in appended.column_names
        mock_metrics.records_skipped_total.labels.assert_any_call(reason="unsafe_field_name")

    @patch("millpond.hoglake.metrics")
    def test_overlong_field_name_dropped_with_metric(self, mock_metrics):
        # The server caps column names at 128 chars
        # (^[A-Za-z_][A-Za-z0-9_-]{0,127}$). Steady state would degrade
        # (the add_column 422s and the column is dropped), but bootstrap
        # ships the whole schema in one create_table — an over-long name
        # there wedges the table forever. Drop it at the same gate as the
        # other unwritable names so both paths degrade identically.
        long_name = "x" * 129
        s, *_, table = _sink()
        assert s.write(pa.table({"uuid": ["a"], long_name: ["x"]})) == 1
        appended = _published(table)
        assert long_name not in appended.column_names
        mock_metrics.records_skipped_total.labels.assert_any_call(reason="unsafe_field_name")

    def test_name_at_the_length_limit_is_kept(self):
        s, *_, table = _sink()
        name = "x" * 128
        s.write(pa.table({"uuid": ["a"], name: ["x"]}))
        assert name in _published(table).column_names

    @patch("millpond.hoglake.metrics")
    def test_hog_prefixed_field_dropped_with_metric(self, mock_metrics):
        # `_hog*` is server-reserved (422 at DDL and append); a payload key
        # with that prefix must not be able to wedge the partition forever.
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a"], "_hog_row_id": [5]}))
        appended = _published(table)
        assert "_hog_row_id" not in appended.column_names
        mock_metrics.records_skipped_total.labels.assert_any_call(reason="unsafe_field_name")


# ---------------------------------------------------------------------------
# write(): bootstrap
# ---------------------------------------------------------------------------


class TestStartupResolution:
    """The catalog is resolved in __init__, so a bad URL, bad credentials
    or an absent catalog is a STARTUP failure — which is what config.py
    and the README have always claimed. Resolving it lazily on the first
    flush meant the pod passed its probes, joined the consumer group,
    accumulated lag, and only then crash-looped."""

    def _construct(self, client, cfg=None):
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            return hoglake.HoglakeSink(cfg or _cfg())

    def test_catalog_resolved_at_construction(self):
        client, *_ = _mock_stack(_EVENTS_COLUMNS)
        self._construct(client)
        client.catalog.assert_called_once_with("millpond")

    def test_missing_catalog_without_data_path_refuses_at_construction(self):
        client, *_ = _mock_stack(_EVENTS_COLUMNS)
        client.catalog.side_effect = NotFoundError("not found", status_code=404)
        with pytest.raises(RuntimeError, match="HOGLAKE_DATA_PATH"):
            self._construct(client)

    def test_unreachable_control_plane_names_the_url(self):
        client, *_ = _mock_stack(_EVENTS_COLUMNS)
        client.catalog.side_effect = httpx.ConnectError("connection refused")
        with pytest.raises(RuntimeError, match="http://localhost:28080"):
            self._construct(client)

    def test_first_write_does_not_re_resolve_the_catalog(self):
        s, client, catalog, ns, table = _sink()
        s.write(_batch())
        client.catalog.assert_called_once()


class TestBootstrap:
    def test_missing_catalog_created_when_data_path_set(self):
        client, catalog, ns, table = _mock_stack(_EVENTS_COLUMNS)
        client.catalog.side_effect = [NotFoundError("no catalog", status_code=404)]
        created = MagicMock()
        created.namespace.return_value = ns
        client.create_catalog.return_value = created
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            s = hoglake.HoglakeSink(_cfg(hoglake_data_path="s3://bucket/millpond/"))
        client.create_catalog.assert_called_once_with(
            "millpond",
            "s3://bucket/millpond/",
            author="millpond/events/0",
            message="startup for events_json: create catalog millpond; HOGLAKE_DATA_PATH=s3://bucket/millpond/",
        )
        assert s.write(_batch()) == 1

    def test_concurrent_catalog_creation_tolerated(self):
        client, catalog, ns, table = _mock_stack(_EVENTS_COLUMNS)
        client.catalog.side_effect = [NotFoundError("no catalog", status_code=404), catalog]
        client.create_catalog.side_effect = AlreadyExistsError("exists", status_code=409)
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            s = hoglake.HoglakeSink(_cfg(hoglake_data_path="s3://bucket/millpond/"))
        assert s.write(_batch()) == 1

    def test_missing_namespace_created(self):
        s, client, catalog, ns, table = _sink()
        catalog.namespace.side_effect = NotFoundError("no ns", status_code=404)
        catalog.create_namespace.return_value = ns
        s.write(_batch())
        catalog.create_namespace.assert_called_once_with(
            "analytics", author="millpond/events/0", message="first flush of events_json: create namespace analytics"
        )

    def test_concurrent_namespace_creation_tolerated(self):
        s, client, catalog, ns, table = _sink()
        catalog.namespace.side_effect = [NotFoundError("no ns", status_code=404), ns]
        catalog.create_namespace.side_effect = AlreadyExistsError("exists", status_code=409)
        assert s.write(_batch()) == 1

    def test_missing_table_created_from_batch_schema(self):
        s, client, catalog, ns, table = _sink()
        ns.table.side_effect = NotFoundError("no table", status_code=404)
        ns.create_table.return_value = table
        s.write(_batch())
        name, schema = ns.create_table.call_args.args
        assert name == "events"
        assert schema.names == ["uuid", "event", "team_id", "properties", "_inserted_at"]
        assert schema.field("_inserted_at").type == pa.timestamp("us", tz="UTC")

    def test_concurrent_table_creation_tolerated(self):
        s, client, catalog, ns, table = _sink()
        ns.table.side_effect = [NotFoundError("no table", status_code=404), table]
        ns.create_table.side_effect = AlreadyExistsError("exists", status_code=409)
        assert s.write(_batch()) == 1

    def test_second_write_uses_cached_table(self):
        s, client, catalog, ns, table = _sink()
        s.write(_batch())
        s.write(_batch())
        assert ns.table.call_count == 1

    def test_reset_caches_forces_reresolve(self):
        s, client, catalog, ns, table = _sink()
        s.write(_batch())
        s.reset_caches()
        s.write(_batch())
        assert ns.table.call_count == 2

    def test_close_closes_client(self):
        s, client, *_ = _sink()
        s.close()
        # Both clients (the mock stands in for both): the write path's and
        # the shape peek's.
        assert client.close.call_count == 2


class TestBootstrapSpecs:
    def _create_flow(self, cfg, created_columns=_EVENTS_COLUMNS):
        s, client, catalog, ns, table = _sink(cfg, columns=created_columns)
        ns.table.side_effect = NotFoundError("no table", status_code=404)
        ns.create_table.return_value = table
        return s, ns, table

    def test_partition_spec_set_with_resolved_field_ids(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None), ("_inserted_at", "month", None)))
        s, ns, table = self._create_flow(cfg)
        s.write(_batch())
        ops_sent = table.alter.call_args.args[0]
        spec_op = next(o for o in ops_sent if o.op == "set_partition_spec")
        fields = spec_op.body["fields"]
        assert fields[0]["source_field_id"] == 3  # team_id
        assert fields[0]["transform"] == "identity"
        assert fields[1]["source_field_id"] == 5  # _inserted_at
        assert fields[1]["transform"] == "month"

    def test_a_spec_ddl_race_verifies_the_winners_spec_instead_of_trusting_it(self):
        """The create-then-declare window with two pods in it: both
        declare the same config-identical specs, the loser gets a 409,
        and it re-reads rather than assuming the winner declared what it
        would have.

        The re-read is the point and it had no test — `_declare_specs`'
        `except CommitConflictError` arm is one of the sink's three
        concurrent-DDL re-resolves, and the only thing standing between
        "the winner declared the same thing" (an assumption) and
        `_verify_specs` proving it.
        """
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, ns, table = self._create_flow(cfg)
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        # What the winner actually declared, which is what the loser's
        # re-read has to return for the verification to pass.
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "identity"))))
        assert s.write(_batch()) == 1
        assert table.info.called, "the losing pod must re-read rather than trust the winner"

    def test_a_spec_ddl_race_whose_winner_declared_something_else_still_stops(self):
        # The verification is not decoration: if the re-read shows a
        # layout config did not ask for, the pod stops rather than
        # writing under it. (A 409 from a pod with DIFFERENT config is
        # exactly how that happens.)
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, ns, table = self._create_flow(cfg)
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "bucket", 16))))
        with pytest.raises(RuntimeError, match="partition spec"):
            s.write(_batch())
        assert s._table is None  # nothing cached: the next attempt re-checks

    def test_bucket_param_carried(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "bucket", 16),))
        s, ns, table = self._create_flow(cfg)
        s.write(_batch())
        spec_op = next(o for o in table.alter.call_args.args[0] if o.op == "set_partition_spec")
        assert spec_op.body["fields"][0]["transform_param"] == 16

    def test_partition_column_missing_from_schema_raises(self):
        cfg = _cfg(hoglake_partition_by=(("nope", "identity", None),))
        s, ns, table = self._create_flow(cfg)
        with pytest.raises(RuntimeError, match="nope"):
            s.write(_batch())

    def test_sort_order_declared_from_sort_by(self):
        cfg = _cfg(sort_by=("team_id", "uuid"))
        s, ns, table = self._create_flow(cfg)
        s.write(_batch())
        ops_sent = table.alter.call_args.args[0]
        sort_op = next(o for o in ops_sent if o.op == "set_sort_order")
        fields = sort_op.body["sort_fields"]
        # asc + nulls_last mirrors main._apply_sort (ascending, at_end)
        assert fields == [
            {"source_field_id": 3, "direction": "asc", "null_order": "nulls_last"},
            {"source_field_id": 1, "direction": "asc", "null_order": "nulls_last"},
        ]

    def test_missing_sort_field_skips_sort_spec_nonfatally(self):
        cfg = _cfg(sort_by=("not_there",))
        s, ns, table = self._create_flow(cfg)
        s.write(_batch())  # no raise
        ops_sent = table.alter.call_args.args[0] if table.alter.call_args else []
        assert not any(o.op == "set_sort_order" for o in ops_sent)

    def test_no_specs_means_no_alter(self):
        s, ns, table = self._create_flow(_cfg())
        s.write(_batch())
        table.alter.assert_not_called()


class TestSpecDeclarationIsAtomicOrRecoverable:
    """Creation is two round trips — create_table, then one alter that
    declares the partition spec and sort order. The window between them
    is the hazard: if the alter fails for anything other than a
    concurrent-DDL 409, the table EXISTS and is UNPARTITIONED, and the
    next attempt used to take the 'table already exists' path and return
    happily. The result was a permanently unpartitioned table, written
    to forever, with no error after the first one."""

    def _create_flow(self, cfg, **stack):
        s, client, catalog, ns, table = _sink(cfg, **stack)
        ns.table.side_effect = NotFoundError("not found", status_code=404)
        return s, ns, table

    def test_alter_failure_is_fatal_and_leaves_no_cached_table(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, ns, table = self._create_flow(cfg)
        table.alter.side_effect = ValidationError("validation", status_code=422)
        with pytest.raises(HoglakeError):
            s.write(_batch())
        assert s._table is None  # nothing cached: the next attempt re-checks

    def test_a_bad_spec_keeps_failing_on_every_later_attempt(self):
        # The config typo case (month(team_id), bucket(float_col, 16)):
        # the server 422s the alter. Attempt 2 finds the table present
        # and unpartitioned — it must re-declare and fail again, not
        # silently accept an unpartitioned table.
        cfg = _cfg(hoglake_partition_by=(("team_id", "month", None),))
        s, client, catalog, ns, table = _sink(cfg)
        ns.table.side_effect = [NotFoundError("not found", status_code=404), table, table]
        table.alter.side_effect = ValidationError(
            "transform 'month' requires a date or timestamp column; 'team_id' is 'long'",
            status_code=422,
        )
        for _ in range(3):
            with pytest.raises(HoglakeError):
                s.write(_batch())
            s.reset_caches()
        assert table.alter.call_count == 3
        table.prepare_append_tables.assert_not_called()

    def test_post_condition_catches_a_spec_the_server_did_not_apply(self):
        # Belt and braces: if the alter reports success but the live spec
        # is not what config asked for, that is still a table millpond
        # must not write to.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, ns, table = self._create_flow(cfg)
        table.alter.side_effect = lambda ops_list, **_attribution: _FakeInfo(columns=tuple(_EVENTS_COLUMNS))
        with pytest.raises(RuntimeError, match="partition spec"):
            s.write(_batch())

    def test_post_condition_covers_the_sort_order_too(self):
        # The sort order is advisory for writers and BINDING for hoglake
        # compaction: a table that silently carries a different one gets
        # every file this pod writes re-sorted. The declaration is
        # checked, not assumed — for both halves of the alter.
        cfg = _cfg(sort_by=("team_id",))
        s, ns, table = self._create_flow(cfg)
        table.alter.side_effect = lambda ops_list, **_attribution: _FakeInfo(
            columns=tuple(_EVENTS_COLUMNS), sort_spec=_sort("uuid")
        )
        with pytest.raises(RuntimeError, match="sort order"):
            s.write(_batch())

    def test_post_condition_covers_a_sort_order_the_server_dropped(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),), sort_by=("team_id",))
        s, ns, table = self._create_flow(cfg)
        # Partition applied, sort silently absent.
        table.alter.side_effect = lambda ops_list, **_attribution: _FakeInfo(
            columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "identity"))
        )
        with pytest.raises(RuntimeError, match="sort order"):
            s.write(_batch())


class TestExistingTableReconciliation:
    """A spec is declared at CREATE. On every later resolve the live spec
    was never looked at, so changing HOGLAKE_PARTITION_BY on a deployed
    pipeline was a silent no-op — the pod logged nothing and kept writing
    under the old layout."""

    def test_matching_spec_is_accepted(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),), sort_by=("uuid",))
        s, client, catalog, ns, table = _sink(
            cfg, partition_spec=_spec(("team_id", "identity")), sort_spec=_sort("uuid")
        )
        assert s.write(_batch()) == 1
        table.alter.assert_not_called()  # nothing to reconcile

    def test_changed_partition_config_fails_loudly(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "bucket", 16),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        with pytest.raises(RuntimeError, match="HOGLAKE_PARTITION_BY"):
            s.write(_batch())

    def test_changed_transform_param_fails_loudly(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "bucket", 32),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "bucket", 16)))
        with pytest.raises(RuntimeError, match="HOGLAKE_PARTITION_BY"):
            s.write(_batch())

    def test_partitioned_table_with_no_configured_spec_fails_loudly(self):
        # The MILLPOND_DESTINATION flip: DUCKLAKE_PARTITION_BY is nulled
        # for hoglake, so the pod's config says 'unpartitioned' about a
        # table that is partitioned. Refuse rather than write on under a
        # layout nobody declared.
        s, client, catalog, ns, table = _sink(_cfg(), partition_spec=_spec(("team_id", "identity")))
        with pytest.raises(RuntimeError, match="HOGLAKE_PARTITION_BY"):
            s.write(_batch())

    def test_unpartitioned_table_with_configured_spec_is_declared(self):
        # The recovery half of the create-then-alter window, and the
        # reason the mismatch check cannot simply raise here: the table
        # exists, the spec does not, config says it should. Declare it.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg)
        assert s.write(_batch()) == 1
        spec_op = next(o for o in table.alter.call_args.args[0] if o.op == "set_partition_spec")
        assert spec_op.body["fields"][0]["source_field_id"] == 3

    def test_changed_sort_config_fails_loudly(self):
        cfg = _cfg(sort_by=("uuid",))
        s, client, catalog, ns, table = _sink(cfg, sort_spec=_sort("team_id"))
        with pytest.raises(RuntimeError, match="MILLPOND_SORT_BY"):
            s.write(_batch())

    def test_missing_sort_field_still_degrades_without_reconciling(self):
        # A sort field absent from the table schema already degrades
        # (warn, write unsorted). That must not turn into a hard failure
        # via the new reconciliation path.
        cfg = _cfg(sort_by=("not_there",))
        s, client, catalog, ns, table = _sink(cfg, sort_spec=_sort("team_id"))
        assert s.write(_batch()) == 1


_AUTHOR = "millpond/events/0"


def _attribution(call) -> tuple[str | None, str | None]:
    """The (author, message) one recorded DDL call carried."""
    return call.kwargs.get("author"), call.kwargs.get("message")


class TestDdlAttribution:
    """Every DDL the sink issues names its writer and the configuration
    that produced it (pyhoglake 1.4.0 `author` / `message`). The author is
    the commits' `millpond/<table>/<ordinal>`, so one snapshot listing
    answers "who wrote this file" and "who created this table" alike; the
    message names each setting by its environment variable.

    The concurrent-creation and concurrent-DDL arms are asserted here as
    well: attribution is two keywords on calls whose failure handling is
    load-bearing, and none of that handling may move."""

    _LAYOUT = dict(
        hoglake_partition_by=(("team_id", "identity", None), ("_inserted_at", "day", None)),
        sort_by=("team_id", "uuid"),
        typed_columns=(("uuid", "uuid"), ("team_id", "bigint")),
    )

    def _create_flow(self, cfg):
        s, client, catalog, ns, table = _sink(cfg)
        ns.table.side_effect = NotFoundError("no table", status_code=404)
        return s, ns, table

    def test_table_creation_names_the_topic_the_schema_and_the_layout_knobs(self):
        s, ns, table = self._create_flow(_cfg(**self._LAYOUT))
        s.write(_batch())
        assert _attribution(ns.create_table.call_args) == (
            _AUTHOR,
            "first flush of events_json: create table analytics.events with 5 columns from the batch; "
            "HOGLAKE_PARTITION_BY=identity(team_id), day(_inserted_at); MILLPOND_SORT_BY=team_id,uuid; "
            "MILLPOND_TYPED_COLUMNS=uuid:uuid,team_id:bigint",
        )

    def test_unset_knobs_read_unset_rather_than_vanishing(self):
        # An unpartitioned table created because HOGLAKE_PARTITION_BY was
        # missing is the case worth being able to see afterwards.
        s, ns, table = self._create_flow(_cfg())
        s.write(_batch())
        assert _attribution(ns.create_table.call_args)[1] == (
            "first flush of events_json: create table analytics.events with 5 columns from the batch; "
            "HOGLAKE_PARTITION_BY=unset; MILLPOND_SORT_BY=unset; MILLPOND_TYPED_COLUMNS=unset"
        )

    def test_concurrent_table_creation_still_loses_to_the_winner(self):
        s, ns, table = self._create_flow(_cfg())
        ns.table.side_effect = [NotFoundError("no table", status_code=404), table]
        ns.create_table.side_effect = AlreadyExistsError("exists", status_code=409)
        assert s.write(_batch()) == 1
        assert _attribution(ns.create_table.call_args)[0] == _AUTHOR
        assert ns.table.call_count == 2  # the loser re-resolved the winner's table
        table.alter.assert_not_called()  # and declared nothing on it

    def test_concurrent_catalog_creation_still_resolves_the_winner(self):
        client, catalog, ns, table = _mock_stack(_EVENTS_COLUMNS)
        client.catalog.side_effect = [NotFoundError("no catalog", status_code=404), catalog]
        client.create_catalog.side_effect = AlreadyExistsError("exists", status_code=409)
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            s = hoglake.HoglakeSink(_cfg(hoglake_data_path="s3://bucket/millpond/"))
        assert _attribution(client.create_catalog.call_args)[0] == _AUTHOR
        assert client.catalog.call_count == 2
        assert s.write(_batch()) == 1

    def test_concurrent_namespace_creation_still_resolves_the_winner(self):
        s, client, catalog, ns, table = _sink()
        # Three resolutions: the table GET through the request-free handle
        # (404, the namespace is missing), the listing on the way to
        # creating it (404), and the re-resolve after another pod won the
        # create (found).
        catalog.namespace.side_effect = [NotFoundError("no ns", status_code=404)] * 2 + [ns]
        catalog.create_namespace.side_effect = AlreadyExistsError("exists", status_code=409)
        assert s.write(_batch()) == 1
        assert _attribution(catalog.create_namespace.call_args)[0] == _AUTHOR
        assert catalog.namespace.call_count == 3

    def test_spec_declaration_names_both_knobs(self):
        s, ns, table = self._create_flow(_cfg(**self._LAYOUT))
        s.write(_batch())
        assert _attribution(table.alter.call_args) == (
            _AUTHOR,
            "first flush of events_json: declare partition spec and sort order; "
            "HOGLAKE_PARTITION_BY=identity(team_id), day(_inserted_at); MILLPOND_SORT_BY=team_id,uuid",
        )

    def test_spec_declaration_names_only_the_ops_it_sent(self):
        # A sort field missing from the schema drops the sort op, and the
        # message must not claim a sort order that was never declared.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),), sort_by=("not_there",))
        s, ns, table = self._create_flow(cfg)
        s.write(_batch())
        assert [o.op for o in table.alter.call_args.args[0]] == ["set_partition_spec"]
        assert _attribution(table.alter.call_args)[1] == (
            "first flush of events_json: declare partition spec; HOGLAKE_PARTITION_BY=identity(team_id)"
        )

    def test_a_spec_ddl_race_still_verifies_the_winner(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, ns, table = self._create_flow(cfg)
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "identity"))))
        assert s.write(_batch()) == 1
        assert _attribution(table.alter.call_args)[0] == _AUTHOR
        assert table.info.called

    def test_recovering_a_missing_partition_spec_says_so(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),), sort_by=("uuid",))
        s, client, catalog, ns, table = _sink(cfg)
        assert s.write(_batch()) == 1
        assert _attribution(table.alter.call_args) == (
            _AUTHOR,
            "recovery for events_json (table exists without its partition spec): declare partition spec "
            "and sort order; HOGLAKE_PARTITION_BY=identity(team_id); MILLPOND_SORT_BY=uuid",
        )

    def test_recovering_a_missing_sort_order_names_the_sort_alone(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),), sort_by=("uuid",))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        assert s.write(_batch()) == 1
        assert _attribution(table.alter.call_args) == (
            _AUTHOR,
            "recovery for events_json (table exists without its sort order): declare sort order; MILLPOND_SORT_BY=uuid",
        )

    def test_a_retried_declaration_describes_itself_identically(self):
        # Deterministic: no clock, no attempt counter. Attempt 1 creates,
        # attempts 2 and 3 find the unspecced table and recover — the two
        # recoveries must read the same.
        cfg = _cfg(hoglake_partition_by=(("team_id", "month", None),))
        s, client, catalog, ns, table = _sink(cfg)
        ns.table.side_effect = [NotFoundError("not found", status_code=404), table, table]
        table.alter.side_effect = ValidationError("bad transform", status_code=422)
        for _ in range(3):
            with pytest.raises(HoglakeError):
                s.write(_batch())
            s.reset_caches()
        messages = [_attribution(c)[1] for c in table.alter.call_args_list]
        assert messages[0].startswith("first flush of events_json: declare partition spec;")
        assert messages[1] == messages[2]
        assert messages[1].startswith("recovery for events_json (table exists without its partition spec)")

    @patch("millpond.hoglake.metrics")
    def test_batched_add_names_every_column_and_its_type(self, mock_metrics):
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a"], "c1": ["x"], "c2": [1], "c3": [1.5]}))
        assert _attribution(table.alter.call_args) == (
            _AUTHOR,
            "schema evolution from events_json: add columns c1 (string), c2 (long), c3 (double)",
        )

    @patch("millpond.hoglake.metrics")
    def test_per_column_fallback_attributes_each_column(self, mock_metrics):
        s, *_, table = _sink()
        applied = table.alter.side_effect

        def alter(ops_list, **attribution):
            if len(ops_list) > 1:
                raise ValidationError("validation", status_code=422)
            return applied(ops_list, **attribution)

        table.alter.side_effect = alter
        s.write(pa.table({"uuid": ["a"], "c1": ["x"], "c2": [1]}))
        assert [_attribution(c) for c in table.alter.call_args_list] == [
            (_AUTHOR, "schema evolution from events_json: add columns c1 (string), c2 (long)"),
            (_AUTHOR, "schema evolution from events_json: add column c1 (string)"),
            (_AUTHOR, "schema evolution from events_json: add column c2 (long)"),
        ]

    @patch("millpond.hoglake.metrics")
    def test_conflicting_add_still_reresolves(self, mock_metrics):
        cols_after = _EVENTS_COLUMNS + [_col("new_col", "string", 6, 6)]
        s, client, catalog, ns, table = _sink()
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info_sequence(
            table,
            [_FakeInfo(columns=tuple(_EVENTS_COLUMNS)), _FakeInfo(columns=tuple(cols_after))],
        )
        s.write(pa.table({"uuid": ["a"], "new_col": ["x"]}))
        assert _attribution(table.alter.call_args) == (
            _AUTHOR,
            "schema evolution from events_json: add column new_col (string)",
        )
        assert "new_col" in _published(table).column_names

    @patch("millpond.hoglake.metrics")
    def test_promote_names_both_types(self, mock_metrics):
        cols = [_col("uuid", "string", 1, 1), _col("count", "int", 2, 2), _col("_inserted_at", "timestamptz", 3, 3)]
        s, *_, table = _sink(columns=cols)
        s.write(pa.table({"uuid": ["a"], "count": [2**40]}))
        assert _attribution(table.alter.call_args) == (
            _AUTHOR,
            "schema evolution from events_json: promote column count from int to long",
        )

    @patch("millpond.hoglake.metrics")
    def test_conflicting_promote_still_reresolves(self, mock_metrics):
        cols_before = _EVENTS_COLUMNS + [_col("count", "int", 6, 6)]
        cols_after = _EVENTS_COLUMNS + [_col("count", "long", 6, 6)]
        s, client, catalog, ns, table = _sink(columns=cols_before)
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info_sequence(
            table,
            [_FakeInfo(columns=tuple(cols_before)), _FakeInfo(columns=tuple(cols_after))],
        )
        s.write(pa.table({"uuid": ["a"], "count": pa.array([7], pa.int64())}))
        assert _attribution(table.alter.call_args)[0] == _AUTHOR
        assert _published(table).column("count").type == pa.int64()
        mock_metrics.schema_columns_widened_total.inc.assert_called_once()

    def test_every_ddl_call_is_attributed(self):
        # The sweep: a cold bootstrap through every creation, the spec
        # declaration, and both evolution ops. Nothing reaches the
        # catalog without an author and a message.
        client, catalog, ns, table = _mock_stack(
            [_col("uuid", "string", 1, 1), _col("count", "int", 2, 2), _col("_inserted_at", "timestamptz", 3, 3)]
        )
        client.catalog.side_effect = [NotFoundError("no catalog", status_code=404)]
        client.create_catalog.return_value = catalog
        catalog.namespace.side_effect = NotFoundError("no ns", status_code=404)
        catalog.create_namespace.return_value = ns
        ns.table.side_effect = NotFoundError("no table", status_code=404)
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            s = hoglake.HoglakeSink(_cfg(hoglake_data_path="s3://bucket/lake/", sort_by=("uuid",)))
        s.write(pa.table({"uuid": ["a"], "count": [2**40], "extra": ["x"]}))
        calls = [
            client.create_catalog.call_args,
            catalog.create_namespace.call_args,
            ns.create_table.call_args,
            *table.alter.call_args_list,
        ]
        assert len(table.alter.call_args_list) == 3  # sort order, add, promote
        for call in calls:
            author, message = _attribution(call)
            assert author == _AUTHOR
            assert message and message.strip()


# ---------------------------------------------------------------------------
# write(): steady state + evolution
# ---------------------------------------------------------------------------


class TestSteadyStateWrite:
    def test_returns_record_count(self):
        s, *_, table = _sink()
        out = s.write(_batch())
        assert out == 1
        assert table.prepare_append_tables.call_count == 1

    def test_inserted_at_stamped_once_per_flush(self):
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a", "b", "c"], "event": ["e", "e", "e"], "team_id": [1, 2, 3]}))
        appended = _published(table)
        col = appended.column("_inserted_at")
        assert col.type == pa.timestamp("us", tz="UTC")
        vals = col.to_pylist()
        assert len(set(vals)) == 1 and vals[0] is not None

    def test_missing_table_columns_null_filled(self):
        # `properties` absent from this batch — upstream removed a column;
        # mirror DuckLake's INSERT BY NAME null-fill.
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a"], "event": ["e"], "team_id": [1]}))
        appended = _published(table)
        assert appended.column("properties").null_count == 1
        assert appended.column("properties").type == pa.string()


class TestEvolution:
    @patch("millpond.hoglake.metrics")
    def test_new_column_added_via_alter(self, mock_metrics):
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a"], "new_col": ["x"]}))
        add_ops = [o for c in table.alter.call_args_list for o in c.args[0] if o.op == "add_column"]
        assert len(add_ops) == 1
        assert add_ops[0].body["column"]["name"] == "new_col"
        assert add_ops[0].body["column"]["type"] == "string"
        mock_metrics.schema_columns_added_total.inc.assert_called_once()

    @patch("millpond.hoglake.metrics")
    def test_add_failure_drops_column_and_continues(self, mock_metrics):
        s, *_, table = _sink()
        table.alter.side_effect = ValidationError("nope", status_code=422)
        s.write(pa.table({"uuid": ["a"], "new_col": ["x"]}))
        appended = _published(table)
        assert "new_col" not in appended.column_names
        mock_metrics.errors_total.labels.assert_any_call(type="schema")

    @patch("millpond.hoglake.metrics")
    def test_conflict_on_add_reresolves_and_proceeds(self, mock_metrics):
        # Another writer added the column concurrently: the 409 must not
        # fail the flush; re-resolve shows the column present.
        #
        # The two reads have to DISAGREE for this to test anything. With
        # one pre-set shape that already carried `new_col`, the bootstrap
        # resolve adopted it, `_evolve_and_align` found nothing to add,
        # and the 409 handler this test is named for never executed —
        # which is how it passed for months while covering nothing. The
        # sequence is: resolve sees the old schema (so the add is
        # attempted and conflicts), re-resolve sees the other writer's
        # column.
        cols_after = _EVENTS_COLUMNS + [_col("new_col", "string", 6, 6)]
        s, client, catalog, ns, table = _sink()
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info_sequence(
            table,
            [_FakeInfo(columns=tuple(_EVENTS_COLUMNS)), _FakeInfo(columns=tuple(cols_after))],
        )
        s.write(pa.table({"uuid": ["a"], "new_col": ["x"]}))
        add_ops = [o for c in table.alter.call_args_list for o in c.args[0] if o.op == "add_column"]
        assert [o.body["column"]["name"] for o in add_ops] == ["new_col"], "the add was never attempted"
        appended = _published(table)
        assert "new_col" in appended.column_names
        assert appended.column("new_col").to_pylist() == ["x"]

    @patch("millpond.hoglake.metrics")
    def test_conflict_on_promote_reresolves_and_proceeds(self, mock_metrics):
        # The same race on the OTHER evolution op, which had no test at
        # all: two pods both widen `team_id` long->... no, `count`
        # int->long, one of them loses the DDL race, and the loser's
        # re-resolve shows the column already at the target type. Same
        # posture as the add: degrade, do not fail the flush.
        cols_before = _EVENTS_COLUMNS + [_col("count", "int", 6, 6)]
        cols_after = _EVENTS_COLUMNS + [_col("count", "long", 6, 6)]
        s, client, catalog, ns, table = _sink(columns=cols_before)
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info_sequence(
            table,
            [_FakeInfo(columns=tuple(cols_before)), _FakeInfo(columns=tuple(cols_after))],
        )
        s.write(pa.table({"uuid": ["a"], "count": pa.array([7], pa.int64())}))
        promote_ops = [o for c in table.alter.call_args_list for o in c.args[0] if o.op == "promote_column"]
        assert promote_ops and promote_ops[0].body == {"name": "count", "to": "long"}
        # The winner's widening is what the flush writes against.
        assert _published(table).column("count").type == pa.int64()
        mock_metrics.schema_columns_widened_total.inc.assert_called_once()

    @patch("millpond.hoglake.metrics")
    def test_a_promote_conflict_the_winner_did_not_resolve_degrades(self, mock_metrics):
        # The other half: the 409 was not another pod declaring the same
        # widening, so the re-resolve still shows the narrow type. The
        # column stays as it is and the append-side cast decides per
        # value — logged and metricked, never fatal.
        cols_before = _EVENTS_COLUMNS + [_col("count", "int", 6, 6)]
        s, client, catalog, ns, table = _sink(columns=cols_before)
        table.alter.side_effect = CommitConflictError("concurrent DDL", status_code=409)
        _set_info(table, _FakeInfo(columns=tuple(cols_before)))
        assert s.write(pa.table({"uuid": ["a"], "count": pa.array([7], pa.int64())})) == 1
        mock_metrics.schema_columns_widened_total.inc.assert_not_called()
        mock_metrics.errors_total.labels.assert_any_call(type="schema")

    @patch("millpond.hoglake.metrics")
    def test_several_new_columns_share_one_alter(self, mock_metrics):
        # /alter applies its op list in order, atomically, as ONE DDL
        # commit. A column per commit multiplies the catalog's
        # commit-lock traffic by the width of the schema drift, and each
        # one is a separate chance to lose the concurrent-DDL race.
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a"], "c1": ["x"], "c2": [1], "c3": [1.5]}))
        add_calls = [c for c in table.alter.call_args_list if any(o.op == "add_column" for o in c.args[0])]
        assert len(add_calls) == 1
        assert [o.body["column"]["name"] for o in add_calls[0].args[0]] == ["c1", "c2", "c3"]
        # One counter bump of 3, not three bumps of 1 — same total.
        mock_metrics.schema_columns_added_total.inc.assert_called_once_with(3)

    @patch("millpond.hoglake.metrics")
    def test_batched_alter_failure_degrades_per_column(self, mock_metrics):
        # The batch is an optimization, never a semantics change: if one
        # column in the batch is unacceptable the whole alter fails
        # (it is one transaction), so fall back to the per-column loop
        # and keep the columns that CAN land.
        s, *_, table = _sink()
        applied = table.alter.side_effect  # the helper that mutates the mock's live columns

        def alter(ops_list, **attribution):
            if len(ops_list) > 1:
                raise ValidationError("validation", status_code=422)
            if ops_list[0].body.get("column", {}).get("name") == "bad_col":
                raise ValidationError("validation", status_code=422)
            return applied(ops_list, **attribution)

        table.alter.side_effect = alter
        s.write(pa.table({"uuid": ["a"], "good_col": ["x"], "bad_col": ["y"]}))
        appended = _published(table)
        assert "good_col" in appended.column_names
        assert "bad_col" not in appended.column_names
        mock_metrics.errors_total.labels.assert_any_call(type="schema")

    @patch("millpond.hoglake.metrics")
    def test_unmappable_type_never_reaches_the_batch(self, mock_metrics):
        # A column with no hoglake type mapping is dropped before the
        # alter is built — it must not take the whole batched alter down
        # with it.
        s, *_, table = _sink()
        unmappable = pa.table({"dur": pa.array([1], type=pa.duration("s"))})
        s.write(pa.table({"uuid": ["a"], "ok_col": ["x"]}).append_column("dur", unmappable.column("dur")))
        add_ops = [o for c in table.alter.call_args_list for o in c.args[0] if o.op == "add_column"]
        assert [o.body["column"]["name"] for o in add_ops] == ["ok_col"]
        assert "dur" not in _published(table).column_names

    @patch("millpond.hoglake.metrics")
    def test_int_promoted_to_long(self, mock_metrics):
        cols = [_col("uuid", "string", 1, 1), _col("count", "int", 2, 2), _col("_inserted_at", "timestamptz", 3, 3)]
        s, *_, table = _sink(columns=cols)
        s.write(pa.table({"uuid": ["a"], "count": [2**40]}))
        promote_ops = [o for c in table.alter.call_args_list for o in c.args[0] if o.op == "promote_column"]
        assert promote_ops and promote_ops[0].body == {"name": "count", "to": "long"}
        mock_metrics.schema_columns_widened_total.inc.assert_called_once()

    @patch("millpond.hoglake.metrics")
    def test_float_promoted_to_double(self, mock_metrics):
        cols = [_col("uuid", "string", 1, 1), _col("ratio", "float", 2, 2), _col("_inserted_at", "timestamptz", 3, 3)]
        s, *_, table = _sink(columns=cols)
        s.write(pa.table({"uuid": ["a"], "ratio": [0.5]}))
        promote_ops = [o for c in table.alter.call_args_list for o in c.args[0] if o.op == "promote_column"]
        assert promote_ops and promote_ops[0].body == {"name": "ratio", "to": "double"}

    @patch("millpond.hoglake.metrics")
    def test_unpromotable_mismatch_left_to_append_cast(self, mock_metrics):
        # Table says long, batch says string (all-null inference wobble).
        # No ALTER is issued; the append-side cast handles it (nulls cast
        # cleanly; real garbage fails loudly — same posture as DuckLake's
        # INSERT-side cast).
        s, *_, table = _sink()
        s.write(pa.table({"uuid": ["a"], "team_id": pa.array([None], type=pa.string())}))
        assert table.alter.call_count == 0
        assert table.prepare_append_tables.call_count == 1


class TestRealSerialization:
    """Every other test here reads the in-memory Arrow table the sink
    handed to `prepare_append_tables`, which the mock never serializes —
    so the parquet that lands in the lake was never unit-exercised at
    all. This one encodes it the way pyhoglake's `_encode_group` does
    (into a buffer, no temp file) and reads the footer back.

    The disk path this replaced wrote a real temp file per group and read
    it with `pq.read_table`. Same two assertions, one less filesystem:
    `_prepare` casts to the destination schema and pyhoglake encodes
    exactly what it is given."""

    def test_the_file_written_is_the_table_cast_to_the_destination(self):
        s, client, catalog, ns, table = _sink()
        # team_id arrives as int32; the live column is `long`.
        s.write(pa.table({"uuid": ["a"], "team_id": pa.array([5], type=pa.int32())}))
        written = _real_encode(_published()).read()
        # Column ORDER is the destination's, not the batch's: the
        # prepared path compares schemas position by position.
        assert written.schema.names == [c.name for c in _EVENTS_COLUMNS]
        assert written.column("team_id").type == pa.int64()
        assert written.column("team_id").to_pylist() == [5]
        assert written.column("_inserted_at").type == pa.timestamp("us", tz="UTC")
        assert written.column("_inserted_at").null_count == 0
        assert written.column("properties").null_count == 1  # absent upstream, null-filled

    def test_the_encoded_file_carries_the_destination_field_ids(self):
        # The comparison `prepare_append_tables` actually runs is on the
        # ENCODED footer, field ids included — so a group whose schema
        # carries them is only half the proof; they have to survive the
        # encode. `PARQUET:field_id` metadata is what pyarrow writes into
        # the parquet SchemaElement slots.
        s, client, catalog, ns, table = _sink()
        s.write(pa.table({"uuid": ["a"], "team_id": pa.array([5], type=pa.int32())}))
        schema = _real_encode(_published()).schema_arrow
        ids = [int(schema.field(c.name).metadata[b"PARQUET:field_id"]) for c in _EVENTS_COLUMNS]
        assert ids == [c.field_id for c in _EVENTS_COLUMNS]

    def test_a_partitioned_flush_writes_one_real_file_per_tuple(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [3, 1, 3]}))
        files = [(values, _real_encode(part).read()) for values, part in _groups()]
        assert [values for values, _ in files] == [("3",), ("1",)]
        assert [t.column("uuid").to_pylist() for _, t in files] == [["a", "c"], ["b"]]


class TestPartitionGrouping:
    """The prepared path puts row-to-partition correctness on the client:
    the server validates the SHAPE of what it is told and never opens a
    data file, so a wrong value here mis-prunes reads of that file
    forever."""

    def _info(self, partition_spec):
        return _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=partition_spec)

    def test_groups_follow_first_occurrence_in_the_batch(self):
        # File registration order IS row-id assignment order on the
        # server (rows, then offset), and the batch arrives in the order
        # MILLPOND_SORT_BY put it in. Grouping that reorders — by sort
        # order, by hash order — silently breaks the correspondence
        # between a table's row ids and its declared sort.
        data = pa.table({"uuid": ["a", "b", "c", "d"], "team_id": [3, 1, 3, 2]})
        groups = hoglake._partition_groups(data, self._info(_spec(("team_id", "identity"))))
        assert [values for values, _ in groups] == [("3",), ("1",), ("2",)]
        assert [part.column("uuid").to_pylist() for _, part in groups] == [["a", "c"], ["b"], ["d"]]

    def test_first_occurrence_order_survives_arrows_hash_order(self):
        """The ordering is NOT free, and a handful of groups does not
        prove it: pyarrow's `group_by` emits in hash order, which happens
        to coincide with first-occurrence order for a few keys and stops
        coinciding as soon as there are more. Eight partition values is
        already enough — arrow returns them 0,1,2,3,4,5,7,6 — so this is
        the size at which dropping the explicit ordering shows up."""
        teams = list(range(8))
        rows = 64
        data = pa.table(
            {
                "uuid": [f"u{i}" for i in range(rows)],
                "team_id": [teams[i % len(teams)] for i in range(rows)],
            }
        )
        groups = hoglake._partition_groups(data, self._info(_spec(("team_id", "identity"))))
        assert [values[0] for values, _ in groups] == [str(t) for t in teams]

    def test_every_row_lands_in_exactly_one_group(self):
        data = pa.table({"uuid": [f"u{i}" for i in range(9)], "team_id": [1, 2, 3, 1, 2, 3, 1, 2, 3]})
        groups = hoglake._partition_groups(data, self._info(_spec(("team_id", "identity"))))
        assert sum(part.num_rows for _, part in groups) == 9
        assert (
            sorted(u for _, part in groups for u in part.column("uuid").to_pylist()) == data.column("uuid").to_pylist()
        )

    def test_a_null_source_value_forms_its_own_group(self):
        data = pa.table({"uuid": ["a", "b", "c"], "team_id": pa.array([1, None, 1], type=pa.int64())})
        groups = hoglake._partition_groups(data, self._info(_spec(("team_id", "identity"))))
        assert [values for values, _ in groups] == [("1",), (None,)]

    def test_an_unpartitioned_table_is_one_group(self):
        data = pa.table({"uuid": ["a", "b"], "team_id": [1, 2]})
        groups = hoglake._partition_groups(data, self._info(None))
        assert len(groups) == 1 and groups[0][0] is None

    def test_a_spec_referencing_a_dead_field_id_is_a_permanent_refusal(self):
        data = pa.table({"uuid": ["a"], "team_id": [1]})
        spec = PartitionSpec(spec_id=1, fields=(PartitionField(9999, "identity", None),))
        with pytest.raises(RuntimeError) as caught:
            hoglake._partition_groups(data, self._info(spec))
        assert hoglake.is_retryable(caught.value) is False


class TestFilesWrittenMetric:
    @patch("millpond.hoglake.metrics")
    def test_files_per_flush_counted(self, mock_metrics):
        # Partitioned fanout registers one parquet per partition tuple in
        # one commit; the file count is the compaction-debt feed rate,
        # and it is counted off the registration that was PUBLISHED — so
        # a replayed commit cannot inflate it.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}))
        mock_metrics.hoglake_files_written_total.inc.assert_called_once_with(3)
        assert len(_WRITTEN) == 3  # one parquet per tuple


class TestFlushFanoutMetrics:
    """`millpond_flush_files` and `millpond_flush_file_rows`: how many
    objects a flush wrote, and how many rows went into each.

    The partition fanout writes one object per distinct partition tuple,
    so a flush whose rows reach far enough back in time pays an object
    per old partition however few rows that partition brought. The two
    series separate a WIDE flush from a BIG one, which `flush_size_bytes`
    and `flush_size_records` cannot, and the second one is the only thing
    that can say "most of these objects hold tens of rows."
    """

    OFFSETS = (("events", 0, 30, 41),)

    @staticmethod
    def _rows_per_object(mock_metrics) -> list[int]:
        """The rows-per-object observations of the last flush, in the
        order they were made — which is group order, which is first
        occurrence in the batch."""
        return [call.args[0] for call in mock_metrics.flush_file_rows.observe.call_args_list]

    @patch("millpond.hoglake.metrics")
    def test_a_known_partition_layout_observes_one_value_per_object(self, mock_metrics):
        # Three tuples over seven rows, deliberately lopsided: a 4-row
        # object and a 1-row object in one flush are different facts, and
        # a mean over them is the one summary that hides the fanout
        # problem it exists to show.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        batch = pa.table({"uuid": [f"u{i}" for i in range(7)], "team_id": [1, 1, 1, 1, 2, 3, 3]})
        s.write(batch, kafka_offsets=self.OFFSETS)
        mock_metrics.flush_files.observe.assert_called_once_with(3)
        assert self._rows_per_object(mock_metrics) == [4, 1, 2]
        # The fanout is the same list the file counter is booked from, so
        # the two can never disagree about how wide a flush was.
        mock_metrics.hoglake_files_written_total.inc.assert_called_once_with(3)

    @patch("millpond.hoglake.metrics")
    def test_an_unpartitioned_flush_is_one_object_holding_every_row(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        s.write(_rows(5), kafka_offsets=self.OFFSETS)
        mock_metrics.flush_files.observe.assert_called_once_with(1)
        assert self._rows_per_object(mock_metrics) == [5]

    @patch("millpond.hoglake.metrics")
    def test_a_refused_commit_observes_nothing(self, mock_metrics):
        # The same rule as `hoglake_files_written_total`, for the same
        # reason: a refused commit registered no objects, so a fanout
        # observed here would describe compaction debt the lake does not
        # carry. It also matches how main.py's own flush histograms
        # behave — observed after the write returns, never on the way out
        # of a failure.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError("validation", status_code=422, detail="nope")
        with pytest.raises(ValidationError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        mock_metrics.flush_files.observe.assert_not_called()
        mock_metrics.flush_file_rows.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_failed_prepare_observes_nothing(self, mock_metrics):
        # Objects may well be in the lake here — that is what the orphan
        # counter is for — but nothing registered them, so there is no
        # flush to describe.
        s, client, catalog, ns, table = _sink()
        table.prepare_append_tables.side_effect = HoglakeError("object store is unreachable", status_code=503)
        with pytest.raises(HoglakeError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        mock_metrics.flush_files.observe.assert_not_called()
        mock_metrics.flush_file_rows.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_an_already_published_range_observes_nothing(self, mock_metrics):
        # A receipt answered this range: an earlier process published it,
        # this one published nothing and orphaned its upload. Counting
        # its fanout would book one flush's objects twice across the two
        # pods.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation",
            status_code=422,
            detail="idempotency_key reused with a different request",
        )
        assert s.write(_rows(5), kafka_offsets=self.OFFSETS) == 0
        mock_metrics.flush_files.observe.assert_not_called()
        mock_metrics.flush_file_rows.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_replayed_commit_observes_the_flush_once(self, mock_metrics):
        # An uncertain transport failure re-sends the SAME payload. The
        # objects were uploaded once and registered once, so the fanout is
        # one flush's worth however many sends it took to hear back.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [
            httpx.ReadTimeout("no response"),
            MagicMock(snapshot_id=8, schema_version=1),
        ]
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        s.write(_rows(3), kafka_offsets=self.OFFSETS)
        mock_metrics.flush_files.observe.assert_called_once_with(1)
        assert self._rows_per_object(mock_metrics) == [3]

    @patch("millpond.hoglake.metrics")
    def test_a_registration_without_a_row_count_still_counts_the_object(self, mock_metrics):
        # `record_count` is a required wire field, so this is the
        # defensive read documented in `_observe_fanout`, not a shape
        # pyhoglake produces: the object count stays right and only the
        # rows observation is skipped. Asserted because the alternative —
        # letting a KeyError out — would raise it after the rows were
        # published, from inside main.py's retry loop.
        hoglake._observe_fanout(
            [{"path": "s3://bucket/a.parquet"}, {"path": "s3://bucket/b.parquet", "record_count": 9}]
        )
        mock_metrics.flush_files.observe.assert_called_once_with(2)
        assert self._rows_per_object(mock_metrics) == [9]


def _clock_phases(s, table, catalog, *, prepare_s: float, commit_s: float) -> dict:
    """Drive the sink's clock from the two pyhoglake calls it times:
    `prepare_append_tables` advances it by `prepare_s` BEFORE answering
    (or raising), `commit_prepared` by `commit_s`. Everything else sees a
    frozen clock, so an observation is exactly one call's worth and a
    phase that was not observed has nothing to hide behind. Call it
    AFTER the test has set either mock's `side_effect`; both wrappers
    delegate to what they found. Returns the clock, `{"t": seconds}`, so
    a test can spend time elsewhere and prove it was not observed."""
    clock = {"t": 1000.0}
    s._monotonic = lambda: clock["t"]
    # The configured MOCKS are what is delegated to, not their
    # `side_effect`s, so a side effect that is an exception instance or
    # an answer list keeps the semantics MagicMock gives it.
    inner_prepare = table.prepare_append_tables
    inner_commit = catalog.commit_prepared

    def prepare(*args, **kwargs):
        clock["t"] += prepare_s
        return inner_prepare(*args, **kwargs)

    def commit(*args, **kwargs):
        clock["t"] += commit_s
        return inner_commit(*args, **kwargs)

    table.prepare_append_tables = MagicMock(side_effect=prepare)
    catalog.commit_prepared = MagicMock(side_effect=commit)
    return clock


def _observed(mock_metrics, metric: str) -> list[float]:
    """The histogram's observations in order, rounded past the float
    noise a `1000.0 + 0.1 - 1000.0` fake clock leaves."""
    return [round(call.args[0], 6) for call in getattr(mock_metrics, metric).observe.call_args_list]


def _prepare_observed(mock_metrics) -> list[tuple[str, float]]:
    """`(result, seconds)` per `hoglake_prepare_seconds` observation, in
    order, read off the mock's call log: each `.labels(result=...)` is
    followed by the `.observe()` on the child it returned."""
    out: list[tuple[str, float]] = []
    result = None
    for name, args, kwargs in mock_metrics.hoglake_prepare_seconds.mock_calls:
        if name == "labels":
            result = kwargs["result"]
        elif name == "labels().observe":
            out.append((result, round(args[0], 6)))
    return out


class TestPhaseTimings:
    """`millpond_hoglake_prepare_seconds{result}` and
    `millpond_hoglake_commit_seconds`: the two remote phases of a flush,
    timed around the pyhoglake call that is each one. The semantics are
    on the metrics in metrics.py; in short, the prepare is observed per
    attempt under `result="ok"|"failed"` (so it covers the same attempts
    `variant_encode_seconds` does), the commit only when the server
    answered 200.
    """

    OFFSETS = (("events", 0, 30, 41),)
    DDL = DdlSinceReadSnapshotError(
        "ddl_since_read_snapshot",
        status_code=409,
        detail="concurrent DDL since snapshot 41 on table(s): analytics.events",
        tables=("analytics.events",),
        read_snapshot=41,
    )

    @patch("millpond.hoglake.metrics")
    def test_a_published_flush_observes_each_phase_once(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        _clock_phases(s, table, catalog, prepare_s=7.5, commit_s=0.25)
        assert s.write(_rows(3), kafka_offsets=self.OFFSETS) == 3
        assert _prepare_observed(mock_metrics) == [("ok", 7.5)]
        assert _observed(mock_metrics, "hoglake_commit_seconds") == [0.25]

    @patch("millpond.hoglake.metrics")
    def test_the_prepare_is_timed_around_the_pyhoglake_call_alone(self, mock_metrics):
        # The partition split runs before the call and is NOT in the
        # observation. Pinned by spending 100 s of clock inside
        # `_partition_groups`: a timer that moved earlier in `_prepare`
        # would observe 102, not 2. What millpond spends locally is the
        # difference against main.py's `flush_duration_seconds`, and
        # folding it in here would hide it.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        clock = _clock_phases(s, table, catalog, prepare_s=2.0, commit_s=0.5)
        real_groups = hoglake._partition_groups

        def slow_groups(*args, **kwargs):
            clock["t"] += 100.0
            return real_groups(*args, **kwargs)

        with patch("millpond.hoglake._partition_groups", side_effect=slow_groups) as grouped:
            s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}), kafka_offsets=self.OFFSETS)
        grouped.assert_called_once()
        assert _prepare_observed(mock_metrics) == [("ok", 2.0)]
        assert _observed(mock_metrics, "hoglake_commit_seconds") == [0.5]

    @patch("millpond.hoglake.metrics")
    def test_a_table_without_variant_columns_observes_both_phases(self, mock_metrics):
        # The phase timings are the flush's, not the variant encode's:
        # a plain string table pays the parquet encode and the uploads
        # too. The VARIANT series stay silent for it (asserted under
        # TestVariantColumns); these two do not.
        s, client, catalog, ns, table = _sink()
        assert not any(c.type == "variant" for c in table.state.columns)
        _clock_phases(s, table, catalog, prepare_s=1.0, commit_s=0.1)
        s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert _prepare_observed(mock_metrics) == [("ok", 1.0)]
        assert _observed(mock_metrics, "hoglake_commit_seconds") == [0.1]
        mock_metrics.variant_encode_seconds.labels.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_variant_table_observes_the_prepare_beside_the_encode(self, mock_metrics):
        # Same attempt, two clocks: pyhoglake's `encode_seconds` is the
        # encoder's share, the sink's `prepare_seconds` is the whole
        # call. The dashboard subtracts the sums; here the whole must be
        # at least the part, and both are observed exactly once.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        _clock_phases(s, table, catalog, prepare_s=3.0, commit_s=0.2)
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS) == 3
        assert _prepare_observed(mock_metrics) == [("ok", 3.0)]
        encode = mock_metrics.variant_encode_seconds.labels.return_value.observe
        assert encode.call_count == 1
        assert 0 < encode.call_args.args[0] <= 3.0

    @patch("millpond.hoglake.metrics")
    def test_a_failed_prepare_observes_the_attempt_as_failed_and_no_commit(self, mock_metrics):
        # The upload ran for 40 s before the object store gave up. The
        # attempt is observed as `failed`, timed to the exception —
        # `variant_encode_seconds` is booked for a failed prepare too,
        # and the two must describe the same attempts or their
        # difference reads low. No commit was sent.
        s, client, catalog, ns, table = _sink()
        table.prepare_append_tables.side_effect = HoglakeError("object store is unreachable", status_code=503)
        _clock_phases(s, table, catalog, prepare_s=40.0, commit_s=0.1)
        with pytest.raises(HoglakeError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert _prepare_observed(mock_metrics) == [("failed", 40.0)]
        mock_metrics.hoglake_commit_seconds.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_failed_variant_prepare_books_the_encode_and_the_failed_attempt_together(self, mock_metrics):
        # The asymmetry the `result` label exists to close: the encode
        # ran (and is observed) before the upload failed, so the failed
        # attempt's wall time must be observed beside it.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        encoded = table.prepare_append_tables.side_effect

        def encode_then_fail(*args, **kwargs):
            encoded(*args, **kwargs)
            raise _stamped(HoglakeError("object store is unreachable", status_code=503), 0)

        table.prepare_append_tables.side_effect = encode_then_fail
        _clock_phases(s, table, catalog, prepare_s=12.0, commit_s=0.1)
        with pytest.raises(HoglakeError):
            s.write(_variant_batch(), kafka_offsets=self.OFFSETS)
        assert _prepare_observed(mock_metrics) == [("failed", 12.0)]
        assert mock_metrics.variant_encode_seconds.labels.return_value.observe.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_an_alignment_self_heal_observes_both_attempts(self, mock_metrics):
        # `_prepare_with_self_heal`: pyhoglake's pre-flight refuses the
        # first prepare's columns, the sink re-reads and null-fills, the
        # second returns. Two calls, two observations — `failed` then
        # `ok`, each timed to its own call — and one commit.
        s, client, catalog, ns, table = _sink()
        fake = table.prepare_append_tables.side_effect
        calls = {"n": 0}

        def refuse_once(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise _stamped(ValidationError("prepared Parquet columns differ from destination", status_code=422), 0)
            return fake(*args, **kwargs)

        table.prepare_append_tables.side_effect = refuse_once
        _clock_phases(s, table, catalog, prepare_s=1.5, commit_s=0.3)
        assert s.write(_rows(3), kafka_offsets=self.OFFSETS) == 3
        assert table.prepare_append_tables.call_count == 2
        assert _prepare_observed(mock_metrics) == [("failed", 1.5), ("ok", 1.5)]
        assert _observed(mock_metrics, "hoglake_commit_seconds") == [0.3]

    @patch("millpond.hoglake.metrics")
    def test_a_refused_commit_observes_the_prepare_but_not_the_commit(self, mock_metrics):
        # The upload happened and cost what it cost; the registration
        # was judged and refused. One phase is a fact about this process,
        # the other is a 422 the retry loop and the orphan counter own.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError("validation", status_code=422, detail="nope")
        _clock_phases(s, table, catalog, prepare_s=4.0, commit_s=0.3)
        with pytest.raises(ValidationError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert _prepare_observed(mock_metrics) == [("ok", 4.0)]
        mock_metrics.hoglake_commit_seconds.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_an_already_published_range_does_not_observe_the_commit(self, mock_metrics):
        # A receipt refused the rebuilt payload: this process registered
        # nothing. Its prepare is still observed — the encode and the
        # upload ran, and they are what the sizing question is about.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation",
            status_code=422,
            detail="idempotency_key reused with a different request",
        )
        _clock_phases(s, table, catalog, prepare_s=4.0, commit_s=0.3)
        assert s.write(_rows(5), kafka_offsets=self.OFFSETS) == 0
        assert _prepare_observed(mock_metrics) == [("ok", 4.0)]
        mock_metrics.hoglake_commit_seconds.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_replayed_commit_observes_the_send_that_landed(self, mock_metrics):
        # An uncertain transport failure re-sends the held payload. One
        # prepare, two sends: the first spent 30 s hearing nothing and is
        # not observed (it did not land); the second is, whether the
        # server applied it or answered from its receipt.
        # `hoglake_commit_replays_total` is what says it was a replay.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [
            httpx.ReadTimeout("no response"),
            MagicMock(snapshot_id=8, schema_version=1),
        ]
        _clock_phases(s, table, catalog, prepare_s=5.0, commit_s=30.0)
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        assert _prepare_observed(mock_metrics) == [("ok", 5.0)]
        mock_metrics.hoglake_commit_seconds.observe.assert_not_called()
        s.write(_rows(3), kafka_offsets=self.OFFSETS)
        assert table.prepare_append_tables.call_count == 1
        assert _prepare_observed(mock_metrics) == [("ok", 5.0)]
        assert _observed(mock_metrics, "hoglake_commit_seconds") == [30.0]

    @patch("millpond.hoglake.metrics")
    def test_a_ddl_rebuild_observes_each_prepare_and_the_one_commit(self, mock_metrics):
        # Refused as `ddl_since_read_snapshot`, the payload is dropped and
        # the retry re-encodes and re-uploads: two prepares, each paid for,
        # each observed as `ok` (each RETURNED; the refusal was the
        # commit's). The commit that landed is the second send, and the
        # only one observed — the row counts are booked once for the same
        # reason (TestVariantBookkeeping).
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [self.DDL, MagicMock(snapshot_id=8, schema_version=1)]
        _clock_phases(s, table, catalog, prepare_s=6.0, commit_s=0.4)
        with pytest.raises(hoglake.HoglakeSinkError):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        s.reset_caches()
        assert s.write(_rows(3), kafka_offsets=self.OFFSETS) == 3
        assert table.prepare_append_tables.call_count == 2
        assert _prepare_observed(mock_metrics) == [("ok", 6.0), ("ok", 6.0)]
        assert _observed(mock_metrics, "hoglake_commit_seconds") == [0.4]

    @patch("millpond.hoglake.metrics")
    def test_an_empty_batch_observes_nothing(self, mock_metrics):
        # `write()` returns before anything is resolved or prepared: a
        # zero-row commit would be a 422 the retry loop could never clear.
        s, client, catalog, ns, table = _sink()
        _clock_phases(s, table, catalog, prepare_s=1.0, commit_s=1.0)
        assert s.write(pa.table({"uuid": pa.array([], pa.string()), "team_id": pa.array([], pa.int64())})) == 0
        table.prepare_append_tables.assert_not_called()
        assert _prepare_observed(mock_metrics) == []
        mock_metrics.hoglake_commit_seconds.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_an_all_unplaceable_flush_observes_nothing(self, mock_metrics):
        # Every group's object-prefix value names no prefix (D3):
        # `_prepare` returns None before the timer starts, nothing is
        # encoded, uploaded or committed.
        s, client, catalog, ns, table = _prefixed_sink()
        _clock_phases(s, table, catalog, prepare_s=1.0, commit_s=1.0)
        batch = pa.table({"uuid": ["a", "b", "c"], "team_id": pa.array([None, -5, None], pa.int64())})
        assert s.write(batch, kafka_offsets=self.OFFSETS) == 0
        table.prepare_append_tables.assert_not_called()
        assert _prepare_observed(mock_metrics) == []
        mock_metrics.hoglake_commit_seconds.observe.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_metrics_failure_after_the_upload_does_not_orphan_it(self, mock_metrics, caplog):
        # The observation runs after the objects are in the lake. Raising
        # from it would leave them with no payload to register and no
        # orphan count, and the retry loop would call the TypeError
        # transient — so it is logged and the flush publishes.
        s, client, catalog, ns, table = _sink()
        mock_metrics.hoglake_prepare_seconds.labels.return_value.observe.side_effect = TypeError("metrics broke")
        with caplog.at_level(logging.ERROR, logger="millpond.hoglake"):
            assert s.write(_rows(3), kafka_offsets=self.OFFSETS) == 3
        catalog.commit_prepared.assert_called_once()
        assert _orphans(mock_metrics) == []
        assert s._prepared is None
        assert sum(1 for r in caplog.records if "Could not book the prepare time" in r.message) == 1

    @patch("millpond.hoglake.metrics")
    def test_a_metrics_failure_on_a_failed_prepare_does_not_replace_the_error(self, mock_metrics, caplog):
        # The failed-path observation runs inside the `except` arm, after
        # the orphans are counted and before the encode booking and the
        # re-raise. A TypeError escaping from it would REPLACE the 503 —
        # the retry loop would see a metrics bug instead of a retryable
        # object-store failure — and skip the encode booking under it.
        # So: the HoglakeError propagates, the orphans and the encode
        # are booked, and the failure is one error log line.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        encoded = table.prepare_append_tables.side_effect

        def encode_then_fail(*args, **kwargs):
            encoded(*args, **kwargs)
            raise _stamped(HoglakeError("object store is unreachable", status_code=503), 2)

        table.prepare_append_tables.side_effect = encode_then_fail
        mock_metrics.hoglake_prepare_seconds.labels.return_value.observe.side_effect = TypeError("metrics broke")
        with caplog.at_level(logging.ERROR, logger="millpond.hoglake"):
            with pytest.raises(HoglakeError, match="object store is unreachable"):
                s.write(_variant_batch(), kafka_offsets=self.OFFSETS)
        mock_metrics.hoglake_prepare_seconds.labels.assert_called_once_with(result="failed")
        assert _orphans(mock_metrics) == [("prepare_failed", 2)]
        assert mock_metrics.variant_encode_seconds.labels.return_value.observe.call_count == 1
        assert sum(1 for r in caplog.records if "Could not book the prepare time of a failed prepare" in r.message) == 1
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_a_metrics_failure_after_a_landed_commit_does_not_resend_it(self, mock_metrics, caplog):
        # The commit returned 200. A raise from the observation would
        # leave the payload held; main.py would re-send it, the server
        # would answer from its receipt, and the flush would book a
        # `replayed` it never had. So: logged, rows returned, one send,
        # no replay counted, payload cleared.
        s, client, catalog, ns, table = _sink()
        mock_metrics.hoglake_commit_seconds.observe.side_effect = TypeError("metrics broke")
        with caplog.at_level(logging.ERROR, logger="millpond.hoglake"):
            assert s.write(_rows(3), kafka_offsets=self.OFFSETS) == 3
        catalog.commit_prepared.assert_called_once()
        mock_metrics.hoglake_commit_replays_total.labels.assert_not_called()
        assert s._prepared is None
        assert sum(1 for r in caplog.records if "Could not book the commit time" in r.message) == 1


class TestIdempotentPublication:
    """A commit whose response is lost is indistinguishable from one that
    never happened. The key that makes the retry a REPLAY names the
    destination INCARNATION and the complete Kafka offset range, and the
    uploaded registration is held across retries so the replay is the
    same request byte for byte."""

    OFFSETS = (("events", 0, 30, 41), ("events", 1, 9, 17))

    def _key(self, sink, offsets, table_uuid=TABLE_UUID):
        return _flush_key_for(sink, offsets, table_uuid)

    def test_key_is_derived_from_the_offsets(self):
        s, *_ = _sink()
        first = self._key(s, self.OFFSETS)
        assert first == self._key(s, self.OFFSETS)
        # Order-independent: the same range described differently is the
        # same flush.
        assert first == self._key(s, tuple(reversed(self.OFFSETS)))
        # A different range is a different publication...
        assert first != self._key(s, (("events", 0, 30, 42), ("events", 1, 9, 17)))
        # ...including one that differs only in where it STARTED. A key
        # naming the high offset alone says "everything up to 41", which
        # a rewound partition re-flushing [0, 41] then collides with.
        assert first != self._key(s, (("events", 0, 0, 41), ("events", 1, 9, 17)))
        # And a different table in the same catalog is a different one
        # too: receipts are scoped per CATALOG, not per table.
        other, *_ = _sink(_cfg(hoglake_table="other"))
        assert first != self._key(other, self.OFFSETS)

    def test_key_names_the_namespace(self):
        # Two pipelines with the same table name in different namespaces
        # of one catalog share a receipt space.
        s, *_ = _sink()
        other, *_ = _sink(_cfg(hoglake_namespace="other_ns"))
        assert self._key(s, self.OFFSETS) != self._key(other, self.OFFSETS)

    def test_key_names_the_table_incarnation(self):
        # Receipts survive a table drop — hoglake has no cascade from the
        # table to its receipts. Without the incarnation in the key, a
        # dropped-and-recreated table answers a flush from its
        # PREDECESSOR's receipt and millpond advances offsets over rows
        # that are in a table which no longer exists.
        s, *_ = _sink()
        recreated = "99999999-0000-0000-0000-000000000009"
        assert self._key(s, self.OFFSETS) != self._key(s, self.OFFSETS, recreated)

    def test_key_keeps_each_offset_with_its_partition(self):
        # Partition 0's offsets 0-5 and partition 1's offsets 0-5 are
        # different rows — and at the head of a fresh topic, two
        # partitions carrying the same range is the ordinary case, not a
        # contrived one. A key that names the range without the partition
        # it belongs to calls them the same flush.
        s, *_ = _sink()
        a = self._key(s, (("events", 0, 0, 5),))
        b = self._key(s, (("events", 1, 0, 5),))
        assert a != b
        # And the same two ranges held by opposite partitions.
        c = self._key(s, (("events", 0, 17, 17), ("events", 1, 41, 41)))
        d = self._key(s, (("events", 0, 41, 41), ("events", 1, 17, 17)))
        assert c != d

    def test_pinned_table_info_refuses_replacement_before_spec_reconcile(self, monkeypatch):
        s, client, catalog, ns, table = _sink()
        assert s.write(_rows(1)) == 1
        s._live_info_read_at = None
        reborn = "deadbeef-0000-0000-0000-000000000000"
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), table_uuid=reborn))
        reconciled = []
        monkeypatch.setattr(s, "_reconcile_specs", lambda *args, **kwargs: reconciled.append((args, kwargs)))
        with pytest.raises(hoglake.HoglakeSinkError, match="pins") as held:
            s._table_info(table, expected_table_uuid=TABLE_UUID)
        assert held.value.generation_changed is True
        assert reconciled == []
        assert s._live_info.table_uuid == TABLE_UUID

    @patch("millpond.hoglake.metrics")
    def test_a_stale_handle_refuses_rather_than_publishing_across_incarnations(self, mock_metrics):
        # `_ensure_table` caches its resolved handle for the pod's life,
        # and that handle is a NAME, not an incarnation. A drop+recreate
        # underneath it used to be invisible to every guard at once:
        # `_prepare`'s own `table.info()` rebases pyhoglake's pinned
        # `_info` onto the new incarnation before `prepare_append_tables`
        # reads `self.table_uuid` off it, so the client's pre-flight, the
        # server's `expected_table_uuid` and
        # `_check_destination_still_ours` all compared fresh against
        # fresh and passed. The commit landed on a table this pod had
        # never reconciled, under a key naming the dead one.
        #
        # Unlike `test_a_recreated_table_does_not_answer_from_the_old_receipt`
        # and `test_a_reused_key_against_a_recreated_table_is_not_accepted`,
        # the sink here holds a STALE handle — which is the only state in
        # which the window is open.
        s, client, catalog, ns, table = _sink()
        offsets = (("events", 0, 2, 3),)
        assert s.write(_rows(2), kafka_offsets=(("events", 0, 0, 1),)) == 2

        reborn = "deadbeef-0000-0000-0000-000000000000"
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), table_uuid=reborn))
        table.table_uuid = reborn

        with pytest.raises(IncarnationChangedError):
            s.write(_rows(2), kafka_offsets=offsets)
        assert catalog.commit_prepared.call_count == 1  # nothing published across the seam
        assert s._prepared is None
        # The pre-flight refuses before the first upload, so there is no
        # orphan to count and counting one would send an operator
        # sweeping for an object that does not exist.
        assert _orphans(mock_metrics) == []

        # Retryable: main.py resets caches, the next attempt re-resolves
        # — which is what finally puts the recreated table through
        # `_reconcile_specs` — and the key then names the live one.
        s.reset_caches()
        assert s.write(_rows(2), kafka_offsets=offsets) == 2
        published = catalog.commit_prepared.call_args.args[0]["idempotency_key"]
        assert published == self._key(s, offsets, reborn)
        assert published != self._key(s, offsets, TABLE_UUID)

    def test_key_is_random_without_offsets(self):
        # No identity to recognize a retry by: honest at-least-once
        # rather than a key that could collide across flushes.
        s, *_ = _sink()
        assert self._key(s, None) != self._key(s, None)

    def test_commit_carries_the_derived_key(self):
        s, client, catalog, ns, table = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        payload = catalog.commit_prepared.call_args.args[0]
        assert payload["idempotency_key"] == self._key(s, self.OFFSETS)
        assert payload["author"] == "millpond/events/0"

    def test_the_payload_keeps_its_read_snapshot(self):
        # The field used to come OFF here. `prepare_append_*` binds
        # `read_snapshot` to the snapshot the table info was resolved at,
        # and the server 409s the commit if any DDL touched this table
        # since — which for millpond means "another pod added a column".
        # A frozen payload can never clear that by replaying, and before
        # the typed refusals the answer was an untyped retryable 409, so
        # the sink stripped the field and bought itself a commit with no
        # conflict window at all.
        #
        # Now the refusal is `ddl_since_read_snapshot` /
        # `table_recreated` / a 410, each of which `_commit_prepared`
        # answers by discarding the payload and rebuilding — the recovery
        # a frozen payload actually has. So the basis stays on, which is
        # what lets the server refuse a DDL race at all, and what
        # HOGLAKE_REFUSE_BLIND_PARTITIONED_APPENDS will require.
        s, client, catalog, ns, table = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        assert catalog.commit_prepared.call_args.args[0]["read_snapshot"] == 41

    def test_retry_replays_the_same_payload_without_re_uploading(self):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost"), MagicMock()]
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        # The retry path invalidates caches first, exactly as main.py does.
        s.reset_caches()
        assert s.write(_rows(3), kafka_offsets=self.OFFSETS) == 3
        assert table.prepare_append_tables.call_count == 1  # no second upload
        first, second = (c.args[0] for c in catalog.commit_prepared.call_args_list)
        assert first == second  # byte-identical replay

    @patch("millpond.hoglake.metrics")
    def test_a_resolved_replay_is_visible_to_operators(self, mock_metrics):
        # A commit re-sent after an uncertain outcome that comes back 200
        # is the mechanism WORKING. Previously it was indistinguishable
        # from a first publish, so the only replay an operator could see
        # was the already-published one.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost"), MagicMock()]
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        mock_metrics.hoglake_commit_replays_total.labels.assert_not_called()
        s.reset_caches()
        assert s.write(_rows(3), kafka_offsets=self.OFFSETS) == 3
        mock_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="replayed")

    @patch("millpond.hoglake.metrics")
    def test_a_first_publish_is_not_a_replay(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        s.write(_rows(3), kafka_offsets=self.OFFSETS)
        mock_metrics.hoglake_commit_replays_total.labels.assert_not_called()

    def test_reset_caches_keeps_a_sendable_prepared_payload(self):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [httpx.ConnectError("reset"), MagicMock()]
        with pytest.raises(httpx.ConnectError):
            s.write(_batch(), kafka_offsets=self.OFFSETS)
        s.reset_caches()
        assert s._prepared is not None

    def test_a_different_flush_prepares_again(self):
        s, client, catalog, ns, table = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        s.write(_batch(), kafka_offsets=(("events", 0, 42, 99),))
        assert table.prepare_append_tables.call_count == 2
        keys = {c.args[0]["idempotency_key"] for c in catalog.commit_prepared.call_args_list}
        assert len(keys) == 2

    @patch("millpond.hoglake.metrics")
    def test_a_held_payload_is_never_replayed_for_a_different_flush(self, mock_metrics):
        # The cached payload belongs to ONE offset range. Replaying it
        # for the next flush would publish the previous flush's rows
        # under this flush's offsets and drop these rows on the floor.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost"), MagicMock()]
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        moved_on = (("events", 0, 42, 99),)
        assert s.write(_rows(7), kafka_offsets=moved_on) == 7
        assert table.prepare_append_tables.call_count == 2  # rebuilt, not replayed
        sent = catalog.commit_prepared.call_args.args[0]
        assert sent["idempotency_key"] == self._key(s, moved_on)
        # The abandoned upload is an orphan and is counted as one.
        assert _orphans(mock_metrics) == [("superseded", 1)]

    def test_a_retry_is_recognized_by_its_kafka_identity_not_by_a_re_derived_key(self):
        # The identity the payload was BUILT for is what makes a retry a
        # retry. Re-deriving the key here instead would consult the live
        # table incarnation — which the retry path deliberately has not
        # re-resolved — so a drop+recreate under a held payload would
        # read as "a different flush": the sink would abandon a
        # registration whose commit may well have landed, upload a second
        # copy of the same rows, and publish it under a name the server
        # has no receipt for.
        #
        # Replayed instead, the frozen payload carries its own
        # `expected_table_uuid`, and the commit is where that gets
        # judged.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = httpx.ReadTimeout("response lost")
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        s.reset_caches()
        reborn = "deadbeef-0000-0000-0000-000000000000"
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), table_uuid=reborn))
        table.table_uuid = reborn
        # The replay is sent verbatim and the SERVER judges it: the
        # payload's own `expected_table_uuid` still names the dead
        # incarnation, so the commit comes back 409 `table_recreated`.
        catalog.commit_prepared.side_effect = IncarnationChangedError(
            "table_recreated", status_code=409, table="analytics.events"
        )
        with pytest.raises(hoglake.HoglakeSinkError, match="recreated"):
            s.write(_rows(3), kafka_offsets=self.OFFSETS)
        assert table.prepare_append_tables.call_count == 1  # replayed and judged, never rebuilt
        assert catalog.commit_prepared.call_args.args[0]["appends"][0]["expected_table_uuid"] == TABLE_UUID

    def test_a_replay_resolves_nothing_and_leaves_no_reconciled_cache(self):
        # The replay path short-circuits to the commit, so after a
        # `reset_caches()` it touches neither the namespace nor the
        # table: there is no handle to resolve and nothing to reconcile,
        # and `self._table` must stay empty — that cache means "resolved
        # AND reconciled by `_ensure_table`", and a flush writing under a
        # layout this pod never checked against config is the thing it
        # guards. (Before the pre-commit destination read was retired,
        # this was a statement about `_live_table` deliberately not
        # caching the bare handle it fetched. Now there is no such read,
        # which is a stronger version of the same guarantee.)
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost"), MagicMock(), MagicMock()]
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        s.reset_caches()
        resolves = ns.table.call_count
        assert s.write(_rows(2), kafka_offsets=self.OFFSETS) == 2
        assert s._table is None
        assert ns.table.call_count == resolves  # the replay resolved nothing
        # ...and the consequence that makes it matter: the next ordinary
        # flush still goes through `_ensure_table`'s resolve-and-reconcile.
        assert s.write(_rows(2), kafka_offsets=(("events", 0, 42, 43),)) == 2
        assert ns.table.call_count > resolves

    def test_an_empty_offset_tuple_is_not_an_identity(self):
        # `()` names no rows, so it cannot recognize anything — and
        # treating it as an identity is worse than having none: two
        # consecutive anonymous flushes then match each other, and the
        # second replays the first's payload and drops its own rows on
        # the floor. main.py cannot produce one today (it gates on
        # pending_records > 0), which is exactly why the guard needs a
        # test rather than a caller.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost"), MagicMock()]
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(3), kafka_offsets=())
        assert s.write(_rows(7), kafka_offsets=()) == 7
        assert table.prepare_append_tables.call_count == 2  # rebuilt, never replayed

    @patch("millpond.hoglake.metrics")
    def test_key_reused_with_a_different_payload_publishes_nothing(self, mock_metrics):
        # The crash-restart case: the pod died after the commit applied
        # and before the offsets committed, so Kafka replayed the range
        # and the flush was rebuilt with a fresh `_inserted_at` stamp and
        # fresh file names. The key names this table incarnation and this
        # complete offset range, and the server writes a receipt only in
        # the transaction that publishes — so the rows are in the lake.
        # Publishing the rebuilt copy would duplicate them; failing
        # forever would wedge the partition on rows already there.
        #
        # The exception is built in the shape the SERVER produces:
        # ApiError{error, detail} maps to message="validation" and the
        # sentence in `detail`. A matcher reading `.message` alone sees
        # "validation" and nothing else.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation",
            status_code=422,
            detail="idempotency_key reused with a different request",
        )
        # ZERO, not 5: this process published nothing. Reporting the
        # batch size here is how a writer came to claim 8 rows for a
        # range that had 3 in the lake.
        assert s.write(_rows(5), kafka_offsets=self.OFFSETS) == 0
        mock_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="already_published")
        # The upload we just made is unreferenced and nothing will
        # reclaim it — say so in a metric rather than in nothing.
        assert _orphans(mock_metrics) == [("already_published", 1)]
        assert s._prepared is None

    @patch("millpond.hoglake.metrics")
    def test_a_receipt_is_only_accepted_for_this_incarnation(self, mock_metrics):
        """A receipt from the PREVIOUS incarnation must never stand in for
        a publication to this one.

        This used to be checked by re-reading the table immediately
        before the commit and comparing uuids. That read is gone, and the
        invariant now rests on two things the server cannot get wrong:
        the key NAMES the incarnation (`_flush_key` hashes
        `self._table_uuid` in, so a receipt under this key was written by
        a commit to this table_uuid — see
        `test_key_names_the_table_incarnation`), and the payload carries
        `expected_table_uuid`, which a recreated destination answers with
        409 `table_recreated` rather than with a receipt. The 409 arrives
        as a refusal, not an acceptance: nothing is published, the
        payload is discarded and its upload is counted."""
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = IncarnationChangedError(
            "table_recreated",
            status_code=409,
            detail="table 'analytics.events' no longer has the expected UUID",
            table="analytics.events",
        )
        with pytest.raises(hoglake.HoglakeSinkError, match="recreated"):
            s.write(_rows(5), kafka_offsets=self.OFFSETS)
        assert s._prepared is None
        mock_metrics.hoglake_commit_replays_total.labels.assert_not_called()
        assert _orphans(mock_metrics) == [("table_recreated", 1)]

    # NO UNIT TEST for the composite case "a reused-key 422 arrives for
    # a FOREIGN incarnation". It used to live here as
    # `test_a_reused_key_against_a_recreated_table_is_not_accepted`, and
    # it worked by sequencing the pre-commit table read the sink no
    # longer makes — so the unit-level version could only assert against
    # a mechanism that is gone. The invariant it guarded is now two
    # things, each tested on its own above (`table_uuid` is inside
    # `_flush_key`, so a receipt under this key belongs to this
    # incarnation; and the server answers a recreated destination with
    # 409 `table_recreated` rather than from a receipt). The composite
    # sequence itself is covered end to end against a real server by
    # `test_a_recreated_table_does_not_answer_from_the_old_receipt` in
    # tests/integration/test_hoglake_integration.py.
    @pytest.mark.parametrize(
        "detail",
        [
            "idempotency_key must be a UUID",
            "idempotency_key is required for prepared commits",
        ],
    )
    def test_other_idempotency_errors_are_not_treated_as_published(self, detail):
        # The marker is the whole sentence the server uses for a reuse,
        # not the word "idempotency": every other 422 mentioning the key
        # is a request that was REFUSED, with nothing in the lake.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError("validation", status_code=422, detail=detail)
        with pytest.raises(ValidationError):
            s.write(_batch(), kafka_offsets=self.OFFSETS)

    def test_other_validation_errors_are_not_swallowed(self):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation", status_code=422, detail="path outside the catalog data path"
        )
        with pytest.raises(ValidationError):
            s.write(_batch(), kafka_offsets=self.OFFSETS)

    @pytest.mark.parametrize(
        "exc",
        [
            CommitConflictError("commit_conflict", status_code=409, detail="idempotency_key reused"),
            HoglakeError("internal", status_code=500, detail="idempotency_key reused"),
        ],
    )
    @patch("millpond.hoglake.metrics")
    def test_the_marker_is_only_believed_on_a_422(self, mock_metrics, exc):
        # "these rows are already in the lake" is the one answer that
        # lets millpond advance Kafka offsets over rows it did not
        # write, so it is only ever read off the response the server
        # says it in: a 422. The marker is a SENTENCE in an error body,
        # and `_commit_prepared` catches the whole HoglakeError family —
        # so a 409 or a 5xx whose body happens to echo it (a conflict
        # report quoting the request, a proxy folding a 422 into a 500)
        # reaches this line too. Widening the guard to any HoglakeError
        # trades a retryable failure for silent data loss.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = exc
        with pytest.raises(type(exc)):
            s.write(_rows(5), kafka_offsets=self.OFFSETS)
        mock_metrics.hoglake_commit_replays_total.labels.assert_not_called()


class TestPinnedPublicationHolds:
    """A generation-pinned flush guards DDL and holds across a replacement."""

    OFFSETS = (("events", 0, 0, 0),)

    def test_pinned_schema_addition_passes_generation_guard(self, monkeypatch):
        s, client, catalog, ns, table = _sink()
        batch = _batch().append_column("plan", pa.array(["pro"]))
        seen = []

        def alter(table_arg, ops_arg, *, author, message, expected_table_uuid=None):
            seen.append((table_arg, ops_arg, expected_table_uuid))
            raise hoglake.HoglakeSinkError("stop after alter")

        monkeypatch.setattr(s, "_alter_table", alter)
        with pytest.raises(hoglake.HoglakeSinkError, match="stop after alter"):
            s.write(batch, expected_table_uuid=TABLE_UUID, kafka_offsets=self.OFFSETS)

        assert len(seen) == 1
        assert seen[0][2] == TABLE_UUID
        assert [op.op for op in seen[0][1]] == ["add_column"]
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_pinned_schema_promotion_passes_generation_guard(self, monkeypatch):
        columns = [
            _col("uuid", "string", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "int", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        batch = pa.table(
            {
                "uuid": ["a"],
                "event": ["e"],
                "team_id": pa.array([1], type=pa.int64()),
                "properties": ["{}"],
            }
        )
        seen = []

        def alter(table_arg, ops_arg, *, author, message, expected_table_uuid=None):
            seen.append((table_arg, ops_arg, expected_table_uuid))
            raise hoglake.HoglakeSinkError("stop after alter")

        monkeypatch.setattr(s, "_alter_table", alter)
        with pytest.raises(hoglake.HoglakeSinkError, match="stop after alter"):
            s.write(batch, expected_table_uuid=TABLE_UUID, kafka_offsets=self.OFFSETS)

        assert len(seen) == 1
        assert seen[0][2] == TABLE_UUID
        assert [op.op for op in seen[0][1]] == ["promote_column"]
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_pinned_layout_recovery_passes_generation_guard(self, monkeypatch):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg)
        seen = []

        def alter(table_arg, ops_arg, *, author, message, expected_table_uuid=None):
            seen.append((table_arg, ops_arg, expected_table_uuid))
            raise hoglake.HoglakeSinkError("stop after alter")

        monkeypatch.setattr(s, "_alter_table", alter)
        with pytest.raises(hoglake.HoglakeSinkError, match="stop after alter"):
            s.write(_batch(), expected_table_uuid=TABLE_UUID, kafka_offsets=self.OFFSETS)

        assert len(seen) == 1
        assert seen[0][2] == TABLE_UUID
        assert [op.op for op in seen[0][1]] == ["set_partition_spec"]
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_guarded_alter_sends_expected_uuid_and_holds_recreation(self):
        s, client, catalog, ns, table = _sink()
        table._namespace._catalog._client = client
        table._path.return_value = "/alter"
        client._request.side_effect = IncarnationChangedError("table_recreated", status_code=409)

        with pytest.raises(hoglake.HoglakeSinkError, match="recreated") as held:
            s._alter_table(
                table,
                [hoglake.ops.add_column("plan", pa.string())],
                author="a",
                message="m",
                expected_table_uuid=TABLE_UUID,
            )

        assert held.value.generation_changed is True
        args, kwargs = client._request.call_args
        assert args[:2] == ("POST", "/alter")
        assert kwargs["params"] == {"expected_table_uuid": TABLE_UUID}
        assert kwargs["json"]["ops"][0]["op"] == "add_column"

    def test_pinned_table_info_missing_destination_holds(self):
        s, client, catalog, ns, table = _sink()
        table.info.side_effect = NotFoundError("missing", status_code=404)

        with pytest.raises(hoglake.HoglakeSinkError, match="missing") as held:
            s._table_info(table, expected_table_uuid=TABLE_UUID)

        assert held.value.generation_changed is True

    @patch("millpond.hoglake.metrics")
    def test_pinned_prepare_missing_destination_holds_after_counting_orphans(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        uris = (f"{_URI_BASE}/aaaa-0.parquet", f"{_URI_BASE}/bbbb-1.parquet")
        table.prepare_append_tables.side_effect = _stamped(NotFoundError("missing", status_code=404), 2, uris)

        with pytest.raises(hoglake.HoglakeSinkError, match="missing") as held:
            s.write(_batch(), expected_table_uuid=TABLE_UUID, kafka_offsets=self.OFFSETS)

        assert held.value.generation_changed is True
        assert _orphans(mock_metrics) == [("prepare_failed", 2)]
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_pinned_commit_missing_destination_holds_after_counting_orphans(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = NotFoundError("missing", status_code=404)

        with pytest.raises(hoglake.HoglakeSinkError, match="missing") as held:
            s.write(_batch(), expected_table_uuid=TABLE_UUID, kafka_offsets=self.OFFSETS)

        assert held.value.generation_changed is True
        assert _orphans(mock_metrics) == [("table_recreated", 1)]
        assert s._prepared is None
        assert s._table is None

    @patch("millpond.hoglake.metrics")
    def test_pinned_prepare_recreation_holds_after_counting_orphans(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        uris = (f"{_URI_BASE}/aaaa-0.parquet", f"{_URI_BASE}/bbbb-1.parquet")
        table.prepare_append_tables.side_effect = _stamped(
            IncarnationChangedError("table_recreated", status_code=409), 2, uris
        )

        with pytest.raises(hoglake.HoglakeSinkError, match="recreated") as held:
            s.write(_batch(), expected_table_uuid=TABLE_UUID, kafka_offsets=self.OFFSETS)

        assert held.value.generation_changed is True
        assert held.value.retryable is False
        assert hoglake.is_retryable(held.value) is False
        assert _orphans(mock_metrics) == [("prepare_failed", 2)]
        catalog.commit_prepared.assert_not_called()
        assert s._prepared is None

    @patch("millpond.hoglake.metrics")
    def test_pinned_commit_recreation_holds_after_counting_orphans(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = IncarnationChangedError(
            "table_recreated", status_code=409, table="analytics.events"
        )

        with pytest.raises(hoglake.HoglakeSinkError, match="recreated") as held:
            s.write(_batch(), expected_table_uuid=TABLE_UUID, kafka_offsets=self.OFFSETS)

        assert held.value.generation_changed is True
        assert held.value.retryable is False
        assert hoglake.is_retryable(held.value) is False
        assert _orphans(mock_metrics) == [("table_recreated", 1)]
        assert s._prepared is None
        assert s._table is None


class TestRefusedCommitsDropThePayload:
    """A refusal the server ANSWERED is one transaction that wrote
    nothing, and it means the same thing to every identical resend.

    Holding the payload across one of those made `reset_caches()` inert
    (the replay short-circuits before the table is re-resolved), so a
    409 repeated for the whole retry budget with ONE prepare behind it,
    and the pod crashed having orphaned an upload per cycle."""

    OFFSETS = (("events", 0, 30, 41),)

    # The three typed "the destination moved" refusals are NOT here: they
    # are converted to a retryable `HoglakeSinkError` and have their own
    # class (`TestTypedDestinationMovedRefusals`), which asserts the same
    # discard-and-re-resolve shape plus the cache drop they add.
    @pytest.mark.parametrize(
        "exc",
        [
            CommitConflictError("commit_conflict", status_code=409, detail="removal queue collision"),
            ValidationError("validation", status_code=422, detail="path outside the catalog data path"),
        ],
    )
    @patch("millpond.hoglake.metrics")
    def test_an_answered_refusal_drops_the_payload_and_re_resolves(self, mock_metrics, exc):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = exc
        with pytest.raises(type(exc)):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._prepared is None
        assert _orphans(mock_metrics) == [("commit_refused", 1)]
        # The next attempt (main.py resets caches first) rebuilds rather
        # than re-sending a request the server already judged.
        catalog.commit_prepared.side_effect = None
        s.reset_caches()
        assert s.write(_rows(2), kafka_offsets=self.OFFSETS) == 2
        assert table.prepare_append_tables.call_count == 2
        assert ns.table.call_count == 2  # the table WAS re-resolved

    def test_transport_uncertainty_keeps_the_payload(self):
        # The other half of the rule: no response means no verdict, so
        # the same request must go again.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = httpx.ReadTimeout("no response")
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._prepared is not None

    def test_server_side_5xx_keeps_the_payload(self):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = HoglakeError("commit_queue_timeout", status_code=503)
        with pytest.raises(HoglakeError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._prepared is not None

    @patch("millpond.hoglake.metrics")
    def test_files_written_counts_only_what_the_commit_registered(self, mock_metrics):
        # The counter is the compaction-debt feed rate. A refused commit
        # registers nothing, so counting before the commit lands reports
        # debt the catalog does not have (and hides an orphan).
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError("validation", status_code=422, detail="nope")
        with pytest.raises(ValidationError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        mock_metrics.hoglake_files_written_total.inc.assert_not_called()

    @pytest.mark.parametrize(
        "detail",
        [
            "prepared Parquet schema/field IDs differ from destination",
            "prepared file partition arity differs from destination",
            "prepared file must contain rows",
        ],
    )
    @pytest.mark.parametrize("rows", [1, 3])
    @patch("millpond.hoglake.metrics")
    def test_a_prepare_refusal_that_uploaded_nothing_counts_zero(self, mock_metrics, rows, detail):
        # A pre-upload refusal comes back stamped 0 / (), and the sink
        # books zero because it READ that — not because it reasoned
        # about where in pyhoglake's loop the refusal fires. The
        # reasoning is what this branch got wrong twice: an earlier
        # shape asserted N-1 for a 3-file fanout, which is N-1 phantom
        # orphans every time a concurrent add_column trips the refusal
        # and `write()` self-heals into a flush that SUCCEEDS.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        table.prepare_append_tables.side_effect = _stamped(ValidationError(detail, status_code=None), 0)
        with pytest.raises(ValidationError):
            s.write(
                pa.table({"uuid": [f"u{i}" for i in range(rows)], "team_id": list(range(rows))}),
                kafka_offsets=self.OFFSETS,
            )
        assert _orphans(mock_metrics) == []

    @pytest.mark.parametrize(
        "exc",
        [
            HoglakeError("commit_queue_timeout", status_code=503),
            NotFoundError("table not found", status_code=404),
            IncarnationChangedError("table was recreated"),
            httpx.ReadTimeout("no response"),
            ValueError("badly formed hexadecimal UUID string"),
        ],
    )
    @patch("millpond.hoglake.metrics")
    def test_a_prepare_that_fails_before_the_first_byte_is_not_counted(self, mock_metrics, exc):
        # The catalog-side failures — the key's UUID parse, the
        # read-snapshot refresh, the incarnation pre-flight — all come
        # back stamped zero, so the retry ladder (8 attempts x an 8-way
        # fanout) cannot book 64 phantom orphans a flush.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        table.prepare_append_tables.side_effect = _stamped(exc, 0)
        with pytest.raises(type(exc)):
            s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}), kafka_offsets=self.OFFSETS)
        assert _orphans(mock_metrics) == []

    @patch("millpond.hoglake.metrics")
    def test_a_prepare_that_failed_mid_fanout_counts_exactly_what_landed(self, mock_metrics, caplog):
        # pyarrow's S3 upload failing partway through a fanout: two
        # objects closed cleanly, the third raised. pyhoglake reports
        # the two, so the sink books two — not the fanout width, not
        # nothing.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        uris = (f"{_URI_BASE}/aaaa-0.parquet", f"{_URI_BASE}/bbbb-1.parquet")
        table.prepare_append_tables.side_effect = _stamped(OSError("S3 reset midway"), 2, uris)
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"), pytest.raises(OSError):
            s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}), kafka_offsets=self.OFFSETS)
        assert _orphans(mock_metrics) == [("prepare_failed", 2)]
        assert "Orphaned 2 uploaded parquet file(s)" in caplog.text

    @patch("millpond.hoglake.metrics")
    def test_the_orphan_log_names_the_uris_and_retracts_the_prefix_sweep(self, mock_metrics, caplog):
        # Object names are `{uuid4}-{index}.parquet` under the
        # `{idempotency_key}/` prefix, and a retry under the SAME key
        # writes new names beside the old ones. So an operator who
        # sweeps the prefix after a later attempt succeeds deletes live,
        # committed files. The log names the objects, and says so.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        uris = (f"{_URI_BASE}/aaaa-0.parquet", f"{_URI_BASE}/bbbb-1.parquet")
        table.prepare_append_tables.side_effect = _stamped(OSError("S3 reset midway"), 2, uris)
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"), pytest.raises(OSError):
            s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}), kafka_offsets=self.OFFSETS)
        for uri in uris:
            assert uri in caplog.text
        assert "never the prefix" in caplog.text
        # The old advice — a fanout-width upper bound and the prefix as
        # the thing to sweep — must be gone.
        assert "up to" not in caplog.text

    @patch("millpond.hoglake.metrics")
    def test_the_file_that_failed_is_uncounted_but_flagged_as_possibly_there(self, mock_metrics, caplog):
        # A close that fails can leave a TRUNCATED object behind, and
        # pyhoglake cannot name it. The count is therefore a lower bound
        # on what is in storage, and the log has to say so or the sweep
        # walks past a real object.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        uris = (f"{_URI_BASE}/aaaa-0.parquet",)
        table.prepare_append_tables.side_effect = _stamped(OSError("close failed"), 1, uris)
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"), pytest.raises(OSError):
            s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}), kafka_offsets=self.OFFSETS)
        assert _orphans(mock_metrics) == [("prepare_failed", 1)]
        assert "truncated" in caplog.text

    @patch("millpond.hoglake.metrics")
    def test_a_wide_fanout_logs_a_capped_list_and_says_what_it_omitted(self, mock_metrics, caplog):
        # One line per flush, not one line per team. The cap is a log
        # concern only: the metric still books every object.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        uris = tuple(f"{_URI_BASE}/f{i:03d}-{i}.parquet" for i in range(25))
        table.prepare_append_tables.side_effect = _stamped(OSError("S3 reset midway"), len(uris), uris)
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"), pytest.raises(OSError):
            s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}), kafka_offsets=self.OFFSETS)
        assert _orphans(mock_metrics) == [("prepare_failed", 25)]
        listed = [uri for uri in uris if uri in caplog.text]
        assert len(listed) == hoglake._ORPHAN_URIS_LOGGED
        assert listed == list(uris[: hoglake._ORPHAN_URIS_LOGGED])
        assert f"{len(uris) - hoglake._ORPHAN_URIS_LOGGED} more" in caplog.text

    @patch("millpond.hoglake.metrics")
    def test_an_older_client_without_the_attributes_counts_zero(self, mock_metrics, caplog):
        # The stamp arrived in pyhoglake 1.1.1 (well under the 1.3.0
        # floor), but it is best effort at
        # the source too: pyhoglake suppresses the AttributeError from an
        # exception type whose __slots__ refuse it. Either way the read
        # must degrade to zero, never to a second exception thrown over
        # the first.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        bare = OSError("S3 reset midway")
        assert not hasattr(bare, "uploaded_files")
        table.prepare_append_tables.side_effect = bare
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"), pytest.raises(OSError) as caught:
            s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]}), kafka_offsets=self.OFFSETS)
        assert caught.value is bare  # the original error, not an AttributeError over it
        assert _orphans(mock_metrics) == []

    @patch("millpond.hoglake.metrics")
    def test_a_discarded_payload_names_the_objects_it_orphans(self, mock_metrics, caplog):
        # Retracting the prefix sweep took away the only way an operator
        # could locate these, so the paths the payload already carries
        # have to reach the log.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = CommitConflictError("commit_conflict", status_code=409)
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"), pytest.raises(CommitConflictError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        paths = [f["path"] for f in catalog.commit_prepared.call_args[0][0]["appends"][0]["files"]]
        assert paths
        for path in paths:
            assert path in caplog.text
        assert "never the prefix" in caplog.text

    @patch("millpond.hoglake.metrics")
    def test_an_already_published_flush_names_the_objects_it_orphans(self, mock_metrics, caplog):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation", status_code=422, detail="idempotency_key reused with a different request"
        )
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            assert s.write(_rows(2), kafka_offsets=self.OFFSETS) == 0
        paths = [f["path"] for f in catalog.commit_prepared.call_args[0][0]["appends"][0]["files"]]
        assert paths
        for path in paths:
            assert path in caplog.text

    @patch("millpond.hoglake.metrics")
    def test_close_counts_an_unpublished_payload(self, mock_metrics):
        # SIGTERM between prepare and commit.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = httpx.ReadTimeout("no response")
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        s.close()
        assert _orphans(mock_metrics) == [("shutdown", 1)]


class TestZeroSinkSideReadsPerFlush:
    """The steady-state flush makes no SINK-SIDE catalog read.

    Sink-side, precisely: these are mock assertions on the handles
    millpond itself calls, so they cannot see a read pyhoglake makes
    inside `prepare_append_tables` (its own head refresh, its
    incarnation re-resolve). The wire-level claim — that the whole
    flush is one request — is asserted against a real server in
    `tests/integration/test_hoglake_integration.py`
    (`TestOneRequestPerFlush`), which counts HTTP requests through the
    sink's own httpx client.

    What used to happen per flush: a `table.info()` at the top of
    `_prepare` (whose live-totals scan is a count and two sums over every
    live file row — ~15M on prod-us) and a second one in the pre-commit
    destination check, plus pyhoglake's own catalog head read. The basis
    the server needs to prove the files match the destination is now the
    payload's `read_snapshot`, so the shape is cached and the reads are
    gone: one identity read per resolve, nothing per flush."""

    OFFSETS = (("events", 0, 30, 41),)

    def test_the_first_flush_reads_the_table_once(self):
        s, client, catalog, ns, table = _sink()
        assert s.write(_batch(), kafka_offsets=self.OFFSETS) == 1
        # `_ensure_table` -> `_reconcile_specs`, which is the read that
        # seeds the cache. `_prepare` adds none.
        assert table.info.call_count == 1

    def test_the_second_flush_reads_nothing(self):
        s, client, catalog, ns, table = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        table.info.reset_mock()
        ns.table.reset_mock()
        catalog.namespace.reset_mock()
        catalog.refresh.reset_mock()
        assert s.write(_batch(), kafka_offsets=(("events", 0, 42, 43),)) == 1
        assert table.info.call_count == 0
        # ...and no catalog GET either: no namespace resolve, no table
        # resolve, no head read. The commit is the only request.
        assert ns.table.call_count == 0
        assert catalog.namespace.call_count == 0
        assert catalog.commit_prepared.call_count == 2

    def test_a_long_run_of_flushes_still_reads_nothing(self):
        # The per-flush cost has to be flat, not amortized: a read every
        # Nth flush is still a live-totals scan on prod-us.
        s, client, catalog, ns, table = _sink()
        for i in range(10):
            s.write(_batch(), kafka_offsets=(("events", 0, i, i),))
        assert table.info.call_count == 1

    def test_every_info_read_skips_the_live_totals(self):
        # Bootstrap, reconciliation, the alignment self-heal and the
        # cache refresh all read for the uuid, the columns and the specs.
        # None of them has ever read a total, and the scan that produces
        # them is the whole cost of the call.
        cols_after = _EVENTS_COLUMNS + [_col("other_writer_col", "string", 6, 6)]
        s, client, catalog, ns, table = _sink()
        prepared = table.prepare_append_tables.side_effect
        calls = {"n": 0}

        def prepare(groups, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ValidationError("prepared Parquet schema/field IDs differ from destination", status_code=None)
            return prepared(groups, **kwargs)

        table.prepare_append_tables.side_effect = prepare
        _set_info(table, _FakeInfo(columns=tuple(cols_after)))
        assert s.write(_batch(), kafka_offsets=self.OFFSETS) == 1
        assert table.info.call_count >= 2  # reconcile + the self-heal refresh
        for call in table.info.call_args_list:
            assert call.kwargs.get("totals") is False, f"info read without totals=False: {call}"

    def test_a_reset_makes_the_next_flush_read_again(self):
        # The cached shape belongs to the handle it was read through, so
        # a reset drops it: otherwise the flush after a re-resolve would
        # build against a shape read off the old handle, which this pod
        # has not re-reconciled against config.
        s, client, catalog, ns, table = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        assert s._live_info is not None
        s.reset_caches()
        assert s._live_info is None
        table.info.reset_mock()
        assert s.write(_batch(), kafka_offsets=(("events", 0, 42, 43),)) == 1
        assert table.info.call_count == 1


class TestTheCachedShapeHasATtl:
    """The cache is only safe because it expires sooner than pyhoglake's.

    `read_snapshot` — the commit's whole conflict basis — comes from
    `Table._cache`, which pyhoglake refreshes at half the catalog's
    snapshot retention. Once that happens the basis sits AHEAD of any
    earlier `ALTER`, so the server's conflict scan finds nothing. A sink
    holding an older partition spec would then compute values under the
    superseded transform, pass pyhoglake's only structural check on them
    (arity, unchanged by a same-arity re-spec), pass the footer compare
    (no column moved), and have the commit ACCEPTED with the live
    spec_id stamped on files carrying the old spec's values. Nothing on
    the file or in the request records which transform produced a
    partition value, so no later read can detect it: every scan prunes
    those files wrongly, forever.

    Re-reading at a QUARTER of the retention is what makes that state
    unreachable — the sink always refreshes first, so the spec it
    computes under is never older than the basis the commit carries.
    These tests fail if `_live_info_ttl_s` is removed or raised above
    pyhoglake's half.
    """

    OFFSETS = (("events", 0, 30, 41),)
    RETENTION_S = 3600.0

    def _clocked(self, cfg=None, **kw):
        """A sink whose clock this test drives. `now()` advances it."""
        s, client, catalog, ns, table = _sink(cfg, **kw)
        clock = {"t": 1000.0}
        s._monotonic = lambda: clock["t"]
        # Re-stamp what the bootstrap read took on the real clock, so
        # "age" is measured from this test's zero.
        s._live_info_read_at = clock["t"]
        return s, catalog, table, clock

    def test_the_ttl_is_half_of_pyhoglakes_threshold(self):
        # The INVARIANT, as arithmetic rather than as prose: pyhoglake
        # prepares against its cache while it is younger than
        # retention/2, so anything at retention/2 or above here would let
        # the sink be the staler of the two.
        s, catalog, table, clock = self._clocked()
        assert s._live_info_ttl_s() == self.RETENTION_S / 4
        assert s._live_info_ttl_s() < self.RETENTION_S / 2

    def test_before_the_ttl_a_second_flush_reads_nothing(self):
        s, catalog, table, clock = self._clocked()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        table.info.reset_mock()
        clock["t"] += self.RETENTION_S / 4 - 1
        assert s.write(_batch(), kafka_offsets=(("events", 0, 42, 43),)) == 1
        assert table.info.call_count == 0

    def test_past_the_ttl_the_flush_re_reads_and_uses_the_new_spec(self, monkeypatch):
        """THE P1 CASE, and the one that cannot be seen from outside.

        A same-arity re-spec lands while this pod is running. pyhoglake's
        own cache self-refreshes past it, carrying the conflict window
        with it, so the commit is ACCEPTED — and the only thing wrong
        with the files is that their partition values were computed under
        a transform nothing records. The sink has to notice the new spec
        before pyhoglake stops refusing on its behalf.

        `_reconcile_specs` is stubbed out for this test alone, because
        the two things the TTL refresh buys are independent and have to
        be asserted separately: ANY live spec that differs from config is
        fatal to that check, so leaving it in means every re-spec
        scenario ends in its exception and the value computation below is
        never reached. The tripwire is the next test's subject.
        """
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, catalog, table, clock = self._clocked(cfg, partition_spec=_spec(("team_id", "identity")))
        monkeypatch.setattr(hoglake.HoglakeSink, "_reconcile_specs", lambda self, table, info=None, **kwargs: None)
        s.write(pa.table({"uuid": ["a"], "team_id": [1]}), kafka_offsets=self.OFFSETS)
        assert [values for values, _ in _groups()] == [("1",)], "flush 1 should use identity values"

        # The re-spec, and a clock past the TTL.
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "bucket", 16))))
        table.info.reset_mock()
        clock["t"] += self.RETENTION_S / 4 + 1

        assert s.write(pa.table({"uuid": ["b"], "team_id": [1]}), kafka_offsets=(("events", 0, 42, 43),)) == 1
        assert table.info.call_count == 1, "the TTL must force exactly one re-read"
        values = [v for v, _ in _groups()]
        # bucket(1, 16) is not the identity string "1" — the point is
        # that the VALUES moved, not which bucket it is.
        assert values != [("1",)], "the flush is still computing values under the superseded spec"
        assert len(values) == 1 and values[0][0] is not None
        # And the registration carries them, so what would have been
        # mis-stamped is what the commit now describes.
        assert _committed(catalog)["appends"][0]["files"][0]["partition_values"] == list(values[0])

    def test_a_shape_adopted_without_a_config_check_is_still_reconciled(self):
        """A FRESH shape is not necessarily a RECONCILED one.

        `_adopt_info` is reached from schema evolution and from
        `write()`'s alignment self-heal, and all of those adopt whatever
        layout is live and re-stamp the TTL clock with no config check
        anywhere. The fresh-path early return in `_table_info` therefore
        skipped `_reconcile_specs` entirely for those shapes — and a pod
        drifting columns often enough could keep the shape perpetually
        fresh and postpone the TTL's own reconciliation indefinitely,
        writing under an externally re-specced layout the whole time.

        Driven through the self-heal, which is the shortest path to
        "adopted a fresh external shape mid-flush" that does not involve
        the clock at all: no TTL has expired here.
        """
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, catalog, table, clock = self._clocked(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(pa.table({"uuid": ["a"], "team_id": [1]}), kafka_offsets=self.OFFSETS)

        # The external re-spec, picked up by the self-heal's refresh
        # rather than by a TTL refresh: the clock does not move.
        respecced = _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "bucket", 16)))
        _set_info(table, respecced)
        prepared = table.prepare_append_tables.side_effect
        calls = {"n": 0}

        def prepare(groups, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ValidationError("prepared Parquet schema/field IDs differ from destination", status_code=None)
            return prepared(groups, **kwargs)

        table.prepare_append_tables.side_effect = prepare
        with pytest.raises(hoglake.HoglakeSinkError, match="does not match"):
            s.write(pa.table({"uuid": ["b"], "team_id": [1]}), kafka_offsets=(("events", 0, 42, 43),))

    def test_a_reconciled_layout_is_not_re_checked_every_flush(self):
        # The check is keyed on the LAYOUT, not on the shape: a
        # concurrent add_column changes the columns and must not drag
        # the config comparison onto every schema-evolution flush.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, catalog, table, clock = self._clocked(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(pa.table({"uuid": ["a"], "team_id": [1]}), kafka_offsets=self.OFFSETS)
        with patch.object(hoglake.HoglakeSink, "_reconcile_specs") as reconcile:
            for i in range(5):
                s.write(pa.table({"uuid": ["b"], "team_id": [1]}), kafka_offsets=(("events", 0, i, i),))
        reconcile.assert_not_called()

    def test_past_the_ttl_a_config_divergence_finally_stops_the_pod(self):
        # The second thing the periodic re-read buys: before it, the
        # "config disagrees with the live layout => stop" tripwire ran
        # only at pod start, so a re-spec under a running fleet was
        # silent on every pod that had not restarted.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, catalog, table, clock = self._clocked(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(pa.table({"uuid": ["a"], "team_id": [1]}), kafka_offsets=self.OFFSETS)
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "bucket", 16))))
        clock["t"] += self.RETENTION_S / 4 + 1
        with pytest.raises(hoglake.HoglakeSinkError, match="does not match"):
            s.write(pa.table({"uuid": ["b"], "team_id": [1]}), kafka_offsets=(("events", 0, 42, 43),))

    def test_the_refresh_re_reads_once_not_once_per_flush(self):
        s, catalog, table, clock = self._clocked()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        clock["t"] += self.RETENTION_S / 4 + 1
        table.info.reset_mock()
        for i in range(5):
            s.write(_batch(), kafka_offsets=(("events", 0, i, i),))
        assert table.info.call_count == 1, "the refresh must re-stamp the clock, not re-read every flush"

    def test_an_unreadable_retention_falls_back_rather_than_disabling_the_ttl(self):
        # pyhoglake answers its own assumed retention when the options
        # read fails, and the fallback has to keep the factor-of-two: a
        # TTL of zero would read per flush, and an infinite one would
        # reopen the hazard above.
        s, catalog, table, clock = self._clocked()
        catalog._retention_seconds.side_effect = HoglakeError("options unavailable", status_code=503)
        assert s._live_info_ttl_s() == hoglake._ASSUMED_RETENTION_S / 4

    @pytest.mark.parametrize("answer", [None, 0, -1, "3600", True])
    def test_an_unusable_retention_value_falls_back(self, answer):
        # A pyhoglake that changes the return shape (or a test double
        # that answers a Mock) must not silently make the TTL zero or
        # infinite — both are the hazard, in opposite directions.
        s, catalog, table, clock = self._clocked()
        catalog._retention_seconds.return_value = answer
        assert s._live_info_ttl_s() == hoglake._ASSUMED_RETENTION_S / 4

    def test_a_missing_accessor_falls_back(self):
        # `_retention_seconds` is private. A rename must degrade to the
        # assumed retention, not to an exception on the write path.
        s, catalog, table, clock = self._clocked()
        del catalog._retention_seconds
        catalog.mock_add_spec(["data_path", "commit_prepared", "namespace", "refresh"])
        assert s._live_info_ttl_s() == hoglake._ASSUMED_RETENTION_S / 4

    def test_retention_disabled_never_expires_and_that_is_correct(self):
        # inf: pyhoglake's cache never ages out either, so the basis
        # stays pinned at the sink's own read and ANY later alter is
        # inside the conflict window. The invariant holds trivially.
        s, catalog, table, clock = self._clocked()
        catalog._retention_seconds.return_value = float("inf")
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        table.info.reset_mock()
        clock["t"] += 10**9
        assert s.write(_batch(), kafka_offsets=(("events", 0, 42, 43),)) == 1
        assert table.info.call_count == 0


class TestTypedDestinationMovedRefusals:
    """The three refusals that say "the destination moved under your
    basis", which is what retired the pre-commit destination read.

    Each is a commit the server judged and refused atomically with zero
    rows written, each is permanent for THIS payload (a prepared
    request's `read_snapshot` is frozen, the expiry floor only moves
    forward, an alter does not un-happen), and each is cleared by a
    REBUILT flush. So all three take one path: discard the payload (its
    upload is an orphan and is counted), drop the cached shape so the
    rebuild reads fresh, and raise one retryable `HoglakeSinkError`.

    The conversion is load-bearing, not cosmetic.
    `DdlSinceReadSnapshotError` subclasses `CommitConflictError` — which
    `is_retryable` calls retryable — so leaving it alone would replay a
    payload whose basis can never be accepted. `ReadSnapshotExpiredError`
    subclasses `ExpiredError`, which `is_retryable` calls permanent, so
    leaving THAT alone would crash the pod on a flush a rebuild
    publishes cleanly."""

    OFFSETS = (("events", 0, 30, 41),)

    # (exception, message substring, expected orphan `reason` label).
    # The label is parametrized rather than asserted loosely because it
    # is the only thing that tells these three apart on a dashboard.
    REFUSALS = [
        pytest.param(
            DdlSinceReadSnapshotError(
                "ddl_since_read_snapshot",
                status_code=409,
                detail="concurrent DDL since snapshot 41 on table(s): analytics.events",
                tables=("analytics.events",),
                read_snapshot=41,
            ),
            "schema or partition spec",
            "ddl_since_read_snapshot",
            id="ddl_since_read_snapshot",
        ),
        pytest.param(
            IncarnationChangedError(
                "table_recreated",
                status_code=409,
                detail="table 'analytics.events' no longer has the expected UUID",
                table="analytics.events",
            ),
            "recreated",
            "table_recreated",
            id="table_recreated",
        ),
        pytest.param(
            ReadSnapshotExpiredError(
                "expired",
                status_code=410,
                detail="read_snapshot 41 is below the expiry floor (earliest retained snapshot is 90)",
            ),
            "expired before the commit",
            "read_snapshot_expired",
            id="read_snapshot_expired",
        ),
    ]

    @pytest.mark.parametrize(("exc", "match", "reason"), REFUSALS)
    @patch("millpond.hoglake.metrics")
    def test_the_payload_is_discarded_and_the_cache_dropped(self, mock_metrics, exc, match, reason):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = exc
        with pytest.raises(hoglake.HoglakeSinkError, match=match) as caught:
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        # The server's own exception stays reachable: the operator needs
        # the wire code, and a future caller may want to branch on it.
        assert caught.value.__cause__ is exc
        assert caught.value.retryable is True
        assert hoglake.is_retryable(caught.value) is True
        assert s._prepared is None
        assert s._live_info is None
        assert _orphans(mock_metrics) == [(reason, 1)]
        mock_metrics.hoglake_files_written_total.inc.assert_not_called()
        mock_metrics.hoglake_commit_replays_total.labels.assert_not_called()

    @pytest.mark.parametrize(("exc", "match", "reason"), REFUSALS)
    @patch("millpond.hoglake.metrics")
    def test_the_retry_rebuilds_against_a_fresh_read_and_commits(self, mock_metrics, exc, match, reason):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [exc, MagicMock(snapshot_id=8, schema_version=1)]
        with pytest.raises(hoglake.HoglakeSinkError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        table.info.reset_mock()
        # main.py's retry loop: reset_caches, then the same flush again.
        s.reset_caches()
        assert s.write(_rows(2), kafka_offsets=self.OFFSETS) == 2
        # Rebuilt, not replayed — the refused payload's basis could never
        # be accepted, so re-sending it is a livelock.
        assert table.prepare_append_tables.call_count == 2
        assert table.info.call_count == 1  # read fresh
        assert ns.table.call_count == 2  # the destination WAS re-resolved

    @patch("millpond.hoglake.metrics")
    def test_the_rebuild_computes_values_under_the_spec_that_refused_it(self, mock_metrics):
        """ "Rebuilds against a fresh read" has to mean the LAYOUT, not
        just the columns.

        `ddl_since_read_snapshot` is what a same-arity re-spec looks like
        from the client, and a rebuild that re-read the columns but kept
        the old partition spec would upload a second set of
        mis-partitioned files and have them accepted — the refusal would
        have bought nothing. So: flush 1 under `identity(team_id)` is
        refused, the live spec is `bucket(team_id, 16)` by the time the
        retry reads it, and the retry's groups, registrations and commit
        message all have to describe the bucketed layout.
        """
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        catalog.commit_prepared.side_effect = [
            DdlSinceReadSnapshotError(
                "ddl_since_read_snapshot",
                status_code=409,
                detail="concurrent DDL since snapshot 41 on table(s): analytics.events",
                tables=("analytics.events",),
                read_snapshot=41,
            ),
            MagicMock(snapshot_id=8, schema_version=1),
        ]
        batch = pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 3]})
        with pytest.raises(hoglake.HoglakeSinkError, match="partition spec"):
            s.write(batch, kafka_offsets=self.OFFSETS)
        identity_values = [v for v, _ in _groups()]
        assert identity_values == [("1",), ("2",), ("3",)]

        # The re-spec the server refused the commit over. Config moves
        # with it, because a pod whose config disagreed with the live
        # spec is the case `_reconcile_specs` stops outright.
        s._cfg = _cfg(hoglake_partition_by=(("team_id", "bucket", 16),))
        _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "bucket", 16))))
        s.reset_caches()
        assert s.write(batch, kafka_offsets=self.OFFSETS) == 3

        bucket_values = [v for v, _ in _groups()]
        assert bucket_values != identity_values, "the rebuild kept the superseded spec's values"
        assert all(v[0] is not None for v in bucket_values)
        payload = _committed(catalog)
        registered = [tuple(f["partition_values"]) for f in payload["appends"][0]["files"]]
        assert registered == bucket_values
        # The message counts the rebuilt fanout, not the refused one.
        summary = payload["message"].split("\n")[0]
        assert f"records=3 files={len(bucket_values)} partitions={len(bucket_values)} " in summary

    @pytest.mark.parametrize(("exc", "match", "reason"), REFUSALS)
    @patch("millpond.hoglake.metrics")
    def test_the_rebuild_reads_fresh_even_without_a_reset(self, mock_metrics, exc, match, reason):
        """The recovery lives on the refusal, not on `reset_caches()`: a
        caller that retries without resetting must still not rebuild the
        same doomed payload.

        For a RECREATION that means more than dropping the shape, and
        this test used to pass without proving it — the simulated
        recreation left `table.table_uuid` alone, so the rebuild
        re-prepared against an incarnation that was still (as far as the
        mock was concerned) live, and a sink that had kept
        `self._table_uuid` would have looked fine. Now the uuid moves,
        which is what makes the assertions below bite: `_table_uuid` is
        what `_prepare` pins `expected_table_uuid` to AND what
        `_flush_key` hashes, so a sink that only dropped the shape
        rebuilds with the dead incarnation's guard and key and is refused
        identically for the whole retry budget.
        """
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [exc, MagicMock(snapshot_id=8, schema_version=1)]
        with pytest.raises(hoglake.HoglakeSinkError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        # The payload AND its identity go, so the next write cannot be
        # recognized as a replay of it — which is what makes the
        # following call a rebuild rather than a resend.
        assert table.prepare_append_tables.call_count == 1
        assert s._prepared_offsets is None

        reborn = "deadbeef-0000-0000-0000-000000000000"
        if isinstance(exc, IncarnationChangedError):
            # The drop+recreate the server just refused over, now
            # visible to the client: the name resolves to a new uuid.
            _set_info(table, _FakeInfo(columns=tuple(_EVENTS_COLUMNS), table_uuid=reborn))
            table.table_uuid = reborn
            # ...and the handle itself must have been dropped, or the
            # rebuild never re-resolves and never sees any of that.
            assert s._table is None
            assert s._table_uuid is None

        table.info.reset_mock()
        assert s.write(_rows(2), kafka_offsets=self.OFFSETS) == 2
        assert table.info.call_count == 1
        assert table.prepare_append_tables.call_count == 2

        if isinstance(exc, IncarnationChangedError):
            expected = table.prepare_append_tables.call_args.kwargs["expected_table_uuid"]
            assert expected == reborn, "the rebuild still names the dead incarnation"
            published = catalog.commit_prepared.call_args.args[0]["idempotency_key"]
            assert published == _flush_key_for(s, self.OFFSETS, reborn)
            assert published != _flush_key_for(s, self.OFFSETS, TABLE_UUID)

    @pytest.mark.parametrize(("exc", "match", "reason"), REFUSALS)
    def test_pyhoglake_is_told_to_invalidate_its_own_cache_too(self, exc, match, reason):
        # millpond's cached shape is only half of it: the
        # `read_snapshot` a prepare sends comes from pyhoglake's writer
        # cache, so a rebuild against a stale ONE of those re-sends the
        # refused basis. Passing the Table is what makes pyhoglake drop
        # it on a `re_prepare` refusal, and it is not optional dressing —
        # without it the only other way out is `reset_caches()`, which is
        # main.py's to call.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = exc
        with pytest.raises(hoglake.HoglakeSinkError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert catalog.commit_prepared.call_args.kwargs["table"] is table

    @patch("millpond.hoglake.metrics")
    def test_a_plain_commit_conflict_takes_the_ordinary_answered_path(self, mock_metrics):
        # `DdlSinceReadSnapshotError` is a SUBCLASS of
        # `CommitConflictError`, so the arms are ordered: only the
        # subclass is converted, and an ordinary OCC 409 keeps the
        # behaviour it has always had here — the server judged it, so the
        # payload is dropped and the flush rebuilds under fresh object
        # names (which is also what clears the one plain 409 an
        # append-only prepared commit can actually take, a removal-queue
        # path collision).
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = CommitConflictError(
            "commit_conflict", status_code=409, detail="removal queue collision"
        )
        with pytest.raises(CommitConflictError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._prepared is None
        # NOT the typed path: no `HoglakeSinkError`, the server's own
        # exception propagates, and the handle survives (only a
        # recreation invalidates the identity).
        assert s._table is not None
        assert s._table_uuid == TABLE_UUID
        # The cached SHAPE goes, though, and that is the one thing a
        # plain 409 shares with the typed refusals: pyhoglake's
        # invalidation predicate is its own, so the only way to keep
        # "the sink is never staler than pyhoglake's cache" true without
        # re-deriving `_basis_was_cached` here is to drop ours on every
        # judged commit. Over-dropping costs one read on the rebuild
        # this refusal already forces.
        assert s._live_info is None


class TestTheCacheNeverOutlivesPyhoglakes:
    """Every commit the SERVER answered drops the sink's cached shape.

    pyhoglake drops `Table._cache` on a `re_prepare` refusal, on a 410,
    and on any non-retryable refusal whose `read_snapshot` matched that
    cache — a set that includes the reused-key 422 millpond turns into
    SUCCESS and a 5xx (`HoglakeError.retryable` is False on the base
    class). Each of those leaves pyhoglake re-reading on its next
    prepare and the sink not, so pyhoglake's basis moves forward first
    and the same-arity spec-drift hole the TTL exists to close reopens
    INSIDE the TTL.

    The rule is therefore not "mirror pyhoglake's predicate" but "any
    event that can drop pyhoglake's cache drops ours", which is every
    `HoglakeError` out of the commit. These tests pin the two cases that
    are easiest to miss, because neither looks like a cache event: one
    of them is a success and the other is a flat refusal.
    """

    OFFSETS = (("events", 0, 30, 41),)

    @patch("millpond.hoglake.metrics")
    def test_a_reused_key_accept_still_drops_the_shape(self, mock_metrics):
        # The 422 that becomes success. pyhoglake invalidates on it
        # (non-retryable, basis cached) while millpond returns 0 rows and
        # carries on — so without the drop this is the one path that
        # ends in a HEALTHY sink holding a shape staler than pyhoglake's.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation", status_code=422, detail="idempotency_key reused with a different request"
        )
        assert s.write(_rows(5), kafka_offsets=self.OFFSETS) == 0
        assert s._live_info is None
        catalog.commit_prepared.side_effect = None
        table.info.reset_mock()
        assert s.write(_rows(2), kafka_offsets=(("events", 0, 42, 43),)) == 2
        assert table.info.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_a_plain_answered_refusal_drops_the_shape(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation", status_code=422, detail="path outside the catalog data path"
        )
        with pytest.raises(ValidationError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._live_info is None
        catalog.commit_prepared.side_effect = None
        table.info.reset_mock()
        assert s.write(_rows(2), kafka_offsets=(("events", 0, 42, 43),)) == 2
        assert table.info.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_a_5xx_drops_the_shape_but_keeps_the_payload(self, mock_metrics):
        # `HoglakeError.retryable` is False on the base class, so
        # pyhoglake's `_basis_was_cached` arm invalidates on a 503 too.
        # The PAYLOAD still survives — a 5xx is not a verdict on the
        # request — so this is a drop that must not become a discard.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = HoglakeError("commit_queue_timeout", status_code=503)
        with pytest.raises(HoglakeError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._live_info is None
        assert s._prepared is not None

    def test_a_transport_failure_keeps_the_shape(self):
        # The other side of the rule. Nothing was judged, pyhoglake's
        # cache is untouched, and the payload is replayed verbatim with
        # its basis frozen — so there is nothing to be stale about, and
        # dropping would buy a read per flapping network.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = httpx.ReadTimeout("no response")
        with pytest.raises(httpx.ReadTimeout):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._live_info is not None
        assert s._prepared is not None


class TestSpecChangeUnderAPreparedPayload:
    """A registered file carries the partition VALUES the client computed
    and the spec_id the table has when the commit lands. The server never
    opens the file, so a same-arity re-spec between prepare and commit
    stamps identity values as bucket values — silent, permanent
    mis-pruning of every future scan.

    THE GUARD MOVED. The sink used to re-read the destination
    immediately before every publish and compare the live spec against
    the one `_prepare` computed under. Now the payload carries its own
    `read_snapshot` and the SERVER answers it: a partition-spec change is
    an alter, every alter mints one `table_altered` change row, and an
    append-only commit's conflict scan over
    (`table_dropped`, `table_altered`) since that snapshot is therefore
    always the typed `ddl_since_read_snapshot` — atomically, under the
    commit lock, with no client-side read and no residual window between
    the check and the commit."""

    OFFSETS = (("events", 0, 30, 41),)

    @patch("millpond.hoglake.metrics")
    def test_a_same_arity_spec_change_refuses_the_commit(self, mock_metrics):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        # The re-spec lands while the upload is in flight; the server
        # sees it in the conflict window and refuses the commit.
        catalog.commit_prepared.side_effect = DdlSinceReadSnapshotError(
            "ddl_since_read_snapshot",
            status_code=409,
            detail="concurrent DDL since snapshot 41 on table(s): analytics.events",
            tables=("analytics.events",),
            read_snapshot=41,
        )
        with pytest.raises(hoglake.HoglakeSinkError, match="partition spec"):
            s.write(pa.table({"uuid": ["a"], "team_id": [1]}), kafka_offsets=self.OFFSETS)
        assert s._prepared is None
        assert _orphans(mock_metrics) == [("ddl_since_read_snapshot", 1)]

    def test_the_payload_carries_the_basis_that_makes_that_answerable(self):
        # Without `read_snapshot` the commit has no conflict window at
        # all: the file registers its old-spec values under the new
        # spec_id and nothing anywhere can detect it. (It is also the
        # shape HOGLAKE_REFUSE_BLIND_PARTITIONED_APPENDS will refuse.)
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(pa.table({"uuid": ["a"], "team_id": [1]}), kafka_offsets=self.OFFSETS)
        assert catalog.commit_prepared.call_args.args[0]["read_snapshot"] == 41

    def test_the_refusal_is_retryable(self):
        # Unlike the sink's other stops: a REBUILT flush computes its
        # values under the new spec and publishes cleanly.
        err = hoglake.HoglakeSinkError("partition spec ... changed", retryable=True)
        assert hoglake.is_retryable(err) is True

    def test_an_unchanged_spec_commits(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        assert s.write(pa.table({"uuid": ["a"], "team_id": [1]}), kafka_offsets=self.OFFSETS) == 1

    def test_zero_row_batch_never_reaches_the_commit(self):
        # A commit must register at least one file with at least one row;
        # a zero-row flush would be a 422 the retry loop could not clear.
        s, client, catalog, ns, table = _sink()
        assert s.write(_batch().slice(0, 0), kafka_offsets=self.OFFSETS) == 0
        catalog.commit_prepared.assert_not_called()


class TestConcurrentAddDuringAppend:
    """The concurrent-`add_column` race, in both halves.

    `_evolve_and_align` null-fills against the columns it resolved;
    `_prepare` then aligns against the sink's cached `TableInfo`. Another
    writer's add_column puts a name in one of those and not the other.
    The alignment must survive that on its own, and the self-heal behind
    it must match the refusals pyhoglake ACTUALLY raises.

    WHAT CHANGED with the zero-read flush: `_prepare` no longer takes a
    fresh `table.info()`, so the window is no longer "between
    `_evolve_and_align` and `_prepare`" — it is between the read that
    seeded the cache and the commit. Both halves below still hold, and
    the second one is now the PRIMARY path rather than a second line of
    defence: a cached shape that has gone stale is caught by
    `prepare_append_tables` comparing the encoded footer against the
    destination schema it builds from its own (fresher) read, and the
    self-heal answers it.
    """

    def test_a_cached_column_the_batch_lacks_is_null_filled_not_a_keyerror(self):
        # The live-suite failure (`KeyError: Field "col_w1_0" does not
        # exist in schema`): pa.Table.select raises KeyError, not a
        # ValidationError, so the self-heal never fired for its own
        # motivating case — and KeyError classifies as retryable, so the
        # pod burned its whole budget and then crashed.
        #
        # The invariant that retires that arm is unchanged by the cache:
        # `_prepare` null-fills against the SAME info object it then
        # selects names from, so the select can only ever narrow. Here
        # the cached shape carries a column `_evolve_and_align` never saw
        # (another writer added it before this pod resolved the table),
        # which is exactly the shape that used to raise — and it is
        # null-filled without the self-heal being consulted at all.
        cols_after = _EVENTS_COLUMNS + [_col("other_writer_col", "string", 6, 6)]
        s, client, catalog, ns, table = _sink()
        _set_info(table, _FakeInfo(columns=tuple(cols_after)))
        # `table.columns` is what `_ensure_table` adopts first and it is
        # the OLD shape; the cached info the flush aligns to is the new
        # one. One round trip apart in production.
        table.columns = tuple(_EVENTS_COLUMNS)
        assert s.write(_batch()) == 1
        published = _published(table)
        assert "other_writer_col" in published.column_names
        assert published.column("other_writer_col").null_count == published.num_rows
        assert table.prepare_append_tables.call_count == 1  # no self-heal round needed

    @patch("millpond.hoglake.metrics")
    def test_align_refusal_refreshes_and_reappends_once(self, mock_metrics):
        """The self-heal, on the message pyhoglake really raises:
        `prepare_append_tables` compares the ENCODED parquet's schema
        (field IDs included) against the destination and refuses with
        "prepared Parquet schema/field IDs differ from destination"
        (`_encode_group`, client.py:2126 at 1.3.7). The sink must refresh
        the live schema, null-fill, and prepare ONCE more.

        This is the arm that makes the cached shape safe: pyhoglake's own
        cache can refresh to a newer snapshot than millpond's copy, and
        when it does, a column added in between shows up as this refusal
        rather than as a file that silently does not match."""
        cols_after = _EVENTS_COLUMNS + [_col("other_writer_col", "string", 6, 6)]
        s, client, catalog, ns, table = _sink()
        prepared = table.prepare_append_tables.side_effect
        calls = {"n": 0}

        def prepare(groups, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ValidationError("prepared Parquet schema/field IDs differ from destination", status_code=None)
            return prepared(groups, **kwargs)

        table.prepare_append_tables.side_effect = prepare
        _set_info(table, _FakeInfo(columns=tuple(cols_after)))
        assert s.write(_batch()) == 1
        assert table.prepare_append_tables.call_count == 2
        retried = _published(table)
        assert "other_writer_col" in retried.column_names
        assert retried.column("other_writer_col").null_count == retried.num_rows

    @patch("millpond.hoglake.metrics")
    def test_variant_path_column_refusal_also_self_heals(self, mock_metrics):
        # The other real refusal string (parquet_schema.py:197).
        s, client, catalog, ns, table = _sink()
        prepared = table.prepare_append_tables.side_effect
        calls = {"n": 0}

        def prepare(groups, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ValidationError("prepared Parquet columns differ from destination", status_code=None)
            return prepared(groups, **kwargs)

        table.prepare_append_tables.side_effect = prepare
        assert s.write(_batch()) == 1
        assert table.prepare_append_tables.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_partition_arity_refusal_is_not_an_alignment_refusal(self, mock_metrics):
        # "prepared file partition arity differs from destination" is a
        # spec problem, not a column problem: re-aligning cannot fix it,
        # so it must not consume the one self-heal.
        s, *_, table = _sink()
        table.prepare_append_tables.side_effect = ValidationError(
            "prepared file partition arity differs from destination", status_code=None
        )
        with pytest.raises(ValidationError):
            s.write(_batch())
        assert table.prepare_append_tables.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_other_validation_errors_still_raise(self, mock_metrics):
        s, *_, table = _sink()
        table.prepare_append_tables.side_effect = ValidationError("prepared file must contain rows", status_code=None)
        with pytest.raises(ValidationError):
            s.write(_batch())
        assert table.prepare_append_tables.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_persistent_align_refusal_raises_after_one_retry(self, mock_metrics):
        s, *_, table = _sink()
        table.prepare_append_tables.side_effect = ValidationError(
            "prepared Parquet schema/field IDs differ from destination", status_code=None
        )
        with pytest.raises(ValidationError):
            s.write(_batch())
        assert table.prepare_append_tables.call_count == 2


class TestWriteFailurePropagation:
    def test_append_failure_raises(self):
        # At-least-once: a failed write must surface to main.py's retry
        # loop; offsets only commit after write() returns.
        s, *_, table = _sink()
        table.prepare_append_tables.side_effect = CommitConflictError("conflict", status_code=409)
        with pytest.raises(CommitConflictError):
            s.write(_batch())

    def test_incarnation_change_raises(self):
        s, *_, table = _sink()
        table.prepare_append_tables.side_effect = IncarnationChangedError("recreated")
        with pytest.raises(IncarnationChangedError):
            s.write(_batch())


# ---------------------------------------------------------------------------
# Commit message
# ---------------------------------------------------------------------------


def _committed(catalog) -> dict:
    """The payload the last flush published."""
    assert catalog.commit_prepared.call_args is not None, "nothing was committed"
    return catalog.commit_prepared.call_args[0][0]


def _offsets_only(message: str) -> list[str]:
    return message.split("\n")[1:]


class TestCommitMessageFormat:
    """`format_commit_message` is the whole format, as a pure function.

    The snapshot's `message` is the ONLY record of which Kafka offsets a
    snapshot contains: the author names the pipeline, the files name
    object keys, and nothing anywhere else ties a published snapshot back
    to a position in the topic. So the format is pinned by a fixed vector
    here, not merely sampled for substrings.
    """

    VECTOR = dict(
        records=26402,
        files=31,
        partitions=31,
        arrow_bytes=268435456,
        trigger="size",
        version="1.2.3",
        table_uuid=TABLE_UUID,
        codec="zstd-3",
        stats="deferred",
        kafka_offsets=(
            ("clickhouse_events_json", 3, 4128819, 4155470),
            ("clickhouse_events_json", 19, 4130021, 4156802),
        ),
    )

    def test_fixed_vector(self):
        assert hoglake.format_commit_message(**self.VECTOR) == (
            "records=26402 files=31 partitions=31 arrow_bytes=268435456 codec=zstd-3 stats=deferred trigger=size "
            f"millpond=1.2.3 table={TABLE_UUID}\n"
            "offsets clickhouse_events_json p3:4128819-4155470 p19:4130021-4156802 (2)"
        )

    def test_the_summary_names_the_table_incarnation(self):
        # A drop and recreate under the same name is a different table
        # that receipts do not span. Two flushes of the same range into
        # the two incarnations are different publications, and their
        # messages must say so — without this the two snapshots are
        # byte-identical and nothing in the catalog tells them apart.
        other = dict(self.VECTOR, table_uuid="0e0b6c8e-0000-0000-0000-0000000000ff")
        assert hoglake.format_commit_message(**self.VECTOR) != hoglake.format_commit_message(**other)
        assert (
            hoglake.format_commit_message(**other)
            .split("\n")[0]
            .endswith(" table=0e0b6c8e-0000-0000-0000-0000000000ff")
        )

    def test_an_unresolved_incarnation_is_named_unknown(self):
        out = hoglake.format_commit_message(**dict(self.VECTOR, table_uuid=None))
        assert out.split("\n")[0].endswith(" table=unknown")

    def test_ranges_sort_by_partition_number_not_by_text(self):
        # p9 after p10 is what a lexicographic sort gives; an operator
        # scanning for a partition reads the numeric order.
        out = hoglake.format_commit_message(
            **dict(self.VECTOR, kafka_offsets=(("t", 10, 5, 6), ("t", 2, 1, 2), ("t", 9, 3, 4)))
        )
        assert _offsets_only(out) == ["offsets t p2:1-2 p9:3-4 p10:5-6 (3)"]

    def test_one_line_per_topic_sorted_by_topic(self):
        # Millpond consumes one topic today. The format does not depend
        # on that: a second topic gets its own line rather than a second
        # topic name inside the first.
        out = hoglake.format_commit_message(
            **dict(self.VECTOR, kafka_offsets=(("zulu", 0, 7, 8), ("alpha", 1, 1, 2), ("alpha", 0, 3, 4)))
        )
        assert _offsets_only(out) == [
            "offsets alpha p0:3-4 p1:1-2 (2)",
            "offsets zulu p0:7-8 (1)",
        ]

    def test_an_anonymous_flush_gets_the_summary_alone(self):
        # A direct caller (never main.py) supplies no identity; there is
        # nothing truthful to write on an offsets line.
        out = hoglake.format_commit_message(**dict(self.VECTOR, kafka_offsets=()))
        assert "\n" not in out
        assert out.startswith("records=26402 files=31 partitions=31 ")

    def test_an_unpartitioned_flush_says_zero_partitions(self):
        # One file, no partition tuple at all — `partitions` is not a
        # synonym for `files`, it is how many tuples the fanout produced.
        out = hoglake.format_commit_message(**dict(self.VECTOR, files=1, partitions=0))
        assert out.startswith("records=26402 files=1 partitions=0 ")

    @pytest.mark.parametrize(
        ("supplied", "written"),
        [
            ("size", "size"),
            ("time", "interval"),  # the metric label's name for the interval trigger
            ("interval", "interval"),
            ("final", "final"),
            (None, "unknown"),
            ("", "unknown"),
            ("something_else", "unknown"),
        ],
    )
    def test_trigger_vocabulary(self, supplied, written):
        out = hoglake.format_commit_message(**dict(self.VECTOR, trigger=supplied))
        assert f"trigger={written} " in out

    def test_a_version_with_a_space_stays_one_token(self):
        # MILLPOND_SERVICE_VERSION takes any string an operator sets. A
        # space in it would split the summary line's fixed key=value
        # order for anything that reads the line by whitespace.
        summary = hoglake.format_commit_message(**dict(self.VECTOR, version="v1 dirty")).split("\n")[0]
        assert " millpond=v1_dirty " in summary
        assert len(summary.split(" ")) == 9

    def test_an_empty_version_is_named_unknown(self):
        summary = hoglake.format_commit_message(**dict(self.VECTOR, version="")).split("\n")[0]
        assert " millpond=unknown " in summary


class TestCommitMessageTruncation:
    """A pod that owns hundreds of partitions must not write an unbounded
    message. The server stores `message` as unbounded text, so the bound
    is ours."""

    @staticmethod
    def _ranges(n):
        return tuple(("clickhouse_events_json", p, 4128819 + p, 4155470 + p) for p in range(n))

    def _message(self, n, **kw):
        return hoglake.format_commit_message(
            **dict(TestCommitMessageFormat.VECTOR, kafka_offsets=self._ranges(n), **kw)
        )

    def _widest_that_fits(self) -> int:
        """The most ranges that fit under the default limit UNTRUNCATED.

        Measured with the bound lifted, because a truncated line is
        always under the limit — measuring the bounded output would say
        every width fits.
        """
        n = 1
        while len(_offsets_only(self._message(n, limit=10**9))[0].encode()) <= hoglake._MESSAGE_OFFSETS_LIMIT:
            n += 1
        return n - 1

    def test_a_whole_topic_assignment_is_never_truncated(self):
        # The case the limit is sized for: ONE pod owning every
        # partition of the events topic (512), which a shrunk fleet or a
        # single-replica deployment really does produce.
        line = _offsets_only(self._message(512))[0]
        assert line.endswith("(512)")
        assert "more)" not in line

    def test_the_boundary(self):
        fits = self._widest_that_fits()
        assert fits > 512  # a whole 512-partition topic on one pod still fits
        whole = _offsets_only(self._message(fits))[0]
        assert whole.endswith(f"({fits})")
        assert "more)" not in whole

        over = _offsets_only(self._message(fits + 1))[0]
        assert len(over.encode()) <= hoglake._MESSAGE_OFFSETS_LIMIT
        assert over.endswith(" more)")
        kept = len([tok for tok in over.split(" ") if tok.startswith("p")])
        dropped = int(re.search(r"\.\.\. \(\+(\d+) more\)$", over).group(1))
        assert kept + dropped == fits + 1
        # The kept ranges are the FIRST ones, in partition order.
        assert over.startswith("offsets clickhouse_events_json p0:4128819-4155470 p1:")

    def test_a_range_that_exactly_fits_is_kept(self):
        # The truncation guard is `>`, not `>=`: a range whose last byte
        # lands exactly on the limit belongs in the line. Off by one
        # here silently drops a partition from every truncated message.
        parts = [f"p{p}:{4128819 + p}-{4155470 + p}" for p in range(10)]
        head = "offsets clickhouse_events_json"
        exact = " ".join([head, *parts[:5]]) + " ... (+5 more)"
        line = _offsets_only(self._message(10, limit=len(exact.encode())))[0]
        assert line == exact

    def test_the_summary_line_is_never_truncated(self):
        # A limit too small even for the topic name is the floor case:
        # the summary is still whole, and the offsets line keeps the
        # topic and the count of what it could not fit. Nothing trims a
        # topic name — a half-written topic would be a different topic.
        message = self._message(4000, limit=40)
        summary, offsets = message.split("\n")
        assert summary.startswith("records=26402 files=31 partitions=31 ")
        assert offsets == "offsets clickhouse_events_json ... (+4000 more)"

    def test_a_small_limit_keeps_what_fits(self):
        line = _offsets_only(self._message(10, limit=60))[0]
        assert len(line.encode()) <= 60
        assert line.endswith(" more)")


class TestCommitMessageOnThePayload:
    """The message rides the commit payload beside the author."""

    OFFSETS = (("events", 0, 30, 41), ("events", 1, 9, 17))

    def test_summary_and_offsets_reach_the_commit(self):
        s, client, catalog, ns, table = _sink()
        batch = pa.table({"uuid": ["a", "b"], "event": ["e", "e"], "team_id": [1, 2]})
        s.write(batch, kafka_offsets=self.OFFSETS, trigger="size")
        message = _committed(catalog)["message"]
        summary, offsets = message.split("\n")
        assert summary == (
            f"records=2 files=1 partitions=0 arrow_bytes={batch.nbytes} codec=zstd-3 stats=deferred trigger=size "
            f"millpond=1.2.3 table={TABLE_UUID}"
        )
        assert offsets == "offsets events p0:30-41 p1:9-17 (2)"

    def test_the_author_is_still_there(self):
        s, client, catalog, *_ = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS, trigger="size")
        assert _committed(catalog)["author"] == "millpond/events/0"

    def test_partitions_counts_tuples_and_files_counts_objects(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(
            pa.table({"uuid": ["a", "b", "c"], "team_id": [1, 2, 2]}),
            kafka_offsets=self.OFFSETS,
            trigger="interval",
        )
        summary = _committed(catalog)["message"].split("\n")[0]
        assert "records=3 files=2 partitions=2 " in summary
        assert "trigger=interval " in summary

    def test_a_null_partition_value_is_still_a_partition(self):
        # A null source value forms its own group, per Iceberg — a
        # `(None,)` tuple is a partition and is counted. Only an
        # unpartitioned table has no tuple at all.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg, partition_spec=_spec(("team_id", "identity")))
        s.write(
            pa.table({"uuid": ["a", "b"], "team_id": pa.array([None, None], pa.int64())}),
            kafka_offsets=self.OFFSETS,
        )
        assert "records=2 files=1 partitions=1 " in _committed(catalog)["message"]

    def test_an_unpartitioned_table_touches_no_partition_tuple(self):
        s, client, catalog, *_ = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        assert " partitions=0 " in _committed(catalog)["message"]

    def test_a_flush_with_no_trigger_says_unknown(self):
        s, client, catalog, *_ = _sink()
        s.write(_batch(), kafka_offsets=self.OFFSETS)
        assert " trigger=unknown " in _committed(catalog)["message"]

    def test_an_anonymous_flush_has_no_offsets_line(self):
        s, client, catalog, *_ = _sink()
        s.write(_batch())
        assert "\n" not in _committed(catalog)["message"]

    @patch("millpond.hoglake.metrics")
    def test_arrow_bytes_is_the_batch_main_handed_over(self, mock_metrics):
        # Measured BEFORE the unwritable columns are dropped, so the
        # number compares against the flush gate rather than against
        # whatever survived this module. A poison producer key must not
        # quietly shrink the size an operator reconciles with.
        s, client, catalog, *_ = _sink()
        batch = pa.table({"uuid": ["a", "b"], "team_id": [1, 2], "utm-source": ["x", "y"]})
        dropped = hoglake._drop_unwritable_columns(batch)
        assert dropped.nbytes < batch.nbytes, "the fixture must actually drop a column"
        s.write(batch, kafka_offsets=self.OFFSETS, trigger="size")
        assert f" arrow_bytes={batch.nbytes} " in _committed(catalog)["message"]

    @patch("millpond.hoglake.metrics")
    def test_the_message_is_identical_on_a_replay(self, mock_metrics):
        # A retry under the same idempotency key re-sends the payload
        # verbatim, message included. Nothing on the replay path compares
        # the message — the receipt is keyed on the idempotency key alone
        # — but a message that moved between attempts would mean two
        # snapshots could describe the same flush differently, which is
        # exactly what an operator reconciling a gap must be able to rule
        # out.
        s, client, catalog, ns, table = _sink()
        catalog.commit_prepared.side_effect = [
            httpx.ReadTimeout("response lost"),
            MagicMock(snapshot_id=7, schema_version=1),
        ]
        with pytest.raises(httpx.ReadTimeout):
            s.write(_batch(), kafka_offsets=self.OFFSETS, trigger="size")
        s.write(_batch(), kafka_offsets=self.OFFSETS, trigger="size")
        first, second = (c[0][0]["message"] for c in catalog.commit_prepared.call_args_list)
        assert first == second
        assert table.prepare_append_tables.call_count == 1  # replayed, not rebuilt

    def test_a_rebuilt_flush_of_the_same_identity_says_the_same_thing(self):
        # The across-a-restart case: a new process rebuilds the flush
        # from Kafka. Object names and `_inserted_at` differ; the message
        # must not.
        batch = pa.table({"uuid": ["a", "b"], "event": ["e", "e"], "team_id": [1, 2]})
        messages = []
        for _ in range(2):
            s, client, catalog, ns, table = _sink()
            s.write(batch, kafka_offsets=self.OFFSETS, trigger="size")
            messages.append(_committed(catalog)["message"])
        assert messages[0] == messages[1]


class TestTheMessageCannotOrphanAnUpload:
    """The message is built BEFORE the upload, and that ordering is the
    whole safety property.

    `_prepare` splits into "upload the objects" and "hold the request
    that registers them". Everything that can fail after the upload has
    to be accounted for: `prepare_append_tables` failures go through
    `_count_orphans`, which names the objects nobody will ever
    reference. A formatting bug raising after the upload — a
    `TypeError` on some future field, say — would leave those objects
    with no count, no log and no metric, and the retry loop would treat
    it as transient and burn the whole budget on a batch that raises
    identically every time.
    """

    def test_a_formatter_failure_happens_before_any_upload(self, monkeypatch):
        s, client, catalog, ns, table = _sink()
        monkeypatch.setattr(
            hoglake,
            "format_commit_message",
            MagicMock(side_effect=TypeError("a future field is not a string")),
        )
        with pytest.raises(TypeError):
            s.write(_batch(), kafka_offsets=(("events", 0, 30, 41),), trigger="size")
        # Nothing was serialized, nothing was uploaded, nothing was
        # committed — so there is nothing to orphan and nothing to count.
        assert _WRITTEN == []
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_the_message_is_formatted_before_the_upload_call(self):
        # The ordering as a source-level guard, so a later edit that
        # moves the formatting back below the upload fails here rather
        # than in production as an unaccounted orphan. The test above
        # proves the behaviour for one failure; this pins the shape.
        import inspect

        body = inspect.getsource(hoglake.HoglakeSink._prepare)
        assert body.index("format_commit_message(") < body.index("prepare_append_tables(")


# ---------------------------------------------------------------------------
# VARIANT columns
# ---------------------------------------------------------------------------

from pyhoglake import VariantEncodingError, VariantReport, parquet_write_options, write_part  # noqa: E402

_PROPS_DECL = {
    "type": "object",
    "fields": [{"name": "$browser", "type": "string"}, {"name": "n", "type": "int64"}],
}

# The whales shape in miniature: two live variant columns, one declared
# (shredded) and one not, beside the string/long columns the batch always
# carries. millpond never creates these; a setup script did.
_VARIANT_COLUMNS = [
    _col("uuid", "string", 1, 1),
    _col("event", "string", 2, 2),
    _col("team_id", "long", 3, 3),
    _col("properties", "variant", 4, 4, type_params={"shredding": _PROPS_DECL}),
    _col("person_properties", "variant", 5, 5),
    _col("_inserted_at", "timestamptz", 6, 6),
]


def _wire_real_encode(table) -> None:
    """Make the mock `prepare_append_tables` ENCODE every group through
    pyhoglake's real `write_part` before answering with the fake payload.

    The stock stand-in never serializes, which is right for every test
    about the sink's bookkeeping and wrong for the variant ones: the
    encoder is what decides that `not json` is invalid, what the
    `VariantReport` says, and what `raise` raises. Running `write_part`
    here with the kwargs the sink passed (`variant_on_invalid`,
    `variant_report`, the codec) is the same call pyhoglake's own
    `_prepare_append` makes per group, minus the upload."""
    fake = table.prepare_append_tables.side_effect

    def prepare(groups, *, idempotency_key, expected_table_uuid=None, **kwargs):
        options = parquet_write_options(kwargs.get("compression"), kwargs.get("compression_level"))
        for part, _values in groups:
            write_part(
                part,
                table.state.columns,
                write_options=options,
                variant_on_invalid=kwargs["variant_on_invalid"],
                variant_report=kwargs["variant_report"],
            )
        return fake(groups, idempotency_key=idempotency_key, expected_table_uuid=expected_table_uuid, **kwargs)

    table.prepare_append_tables.side_effect = prepare


def _variant_batch(**overrides) -> pa.Table:
    cols = {
        "uuid": ["a", "b", "c"],
        "event": ["e"] * 3,
        "team_id": [1, 1, 2],
        "properties": ['{"$browser": "Chrome", "n": 1}', '{"$browser": "Safari", "n": "not an int"}', None],
    }
    cols.update(overrides)
    return pa.table(cols)


def _prepare_kwargs(table) -> dict:
    return table.prepare_append_tables.call_args.kwargs


class TestVariantColumns:
    """A live `variant` column is written from the same-named string
    column of the batch, retyped to `pa.json_()` for pyhoglake to encode.
    millpond never declares one, never promotes to one, and never
    reports the string-against-variant shape as drift."""

    def test_the_string_batch_column_reaches_prepare_as_json(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        field = _published().schema.field("properties")
        assert field.type == pa.json_()
        assert field.metadata[b"PARQUET:field_id"] == b"4"
        # pyhoglake's own marker, with the declaration: this is the
        # schema `columns_to_arrow_schema(columns, variant="json")`
        # builds, and the one `write_part` checks the footer against.
        assert b"pyhoglake:variant" in field.metadata
        assert b"$browser" in field.metadata[b"pyhoglake:variant"]
        # The text is handed over unparsed.
        assert _published().column("properties").to_pylist() == _variant_batch().column("properties").to_pylist()

    def test_the_policy_and_a_report_reach_prepare(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        kwargs = _prepare_kwargs(table)
        assert kwargs["variant_on_invalid"] == "null"
        assert isinstance(kwargs["variant_report"], VariantReport)

    def test_raise_is_passed_through_from_config(self):
        s, client, catalog, ns, table = _sink(_cfg(hoglake_variant_on_invalid="raise"), columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        assert _prepare_kwargs(table)["variant_on_invalid"] == "raise"

    def test_the_json_retype_is_zero_copy(self):
        # `.cast(target)` from string to the json extension relabels the
        # array: same validity, offsets and data buffers. An
        # unpartitioned table's single group is the aligned batch itself
        # (no filter), so the addresses survive to the prepared group.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        batch = _variant_batch()
        s.write(batch)
        # Chunk 0 on both sides: `combine_chunks` would concatenate, which
        # copies even a single chunk and would hide what is being proved.
        before = batch.column("properties").chunk(0).buffers()
        after = _published().column("properties").chunk(0).storage.buffers()
        assert [b.address for b in before if b is not None] == [b.address for b in after if b is not None]

    @patch("millpond.hoglake.metrics")
    def test_string_against_variant_is_not_drift(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        # No add, no promote, no rewrite: the table's alter was never
        # called, and nothing was booked as a schema error.
        table.alter.assert_not_called()
        for call in mock_metrics.errors_total.labels.call_args_list:
            assert call.kwargs.get("type") != "schema"

    def test_a_missing_variant_column_is_null_filled_as_json(self):
        # The batch never carries person_properties; the live column
        # exists. `column_to_arrow_field` refuses a variant in its default
        # form, so the fill has to ask for the json one.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        column = _published().column("person_properties")
        assert column.type == pa.json_()
        assert column.null_count == 3

    def test_a_non_text_batch_column_against_a_variant_column_is_stringified(self):
        # A producer that sent a bare number for every row: the converter
        # infers int64, and pyarrow cannot cast int64 to the json
        # extension. Text first, then json; `5` is the JSON value 5.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch(properties=[5, 6, None]))
        column = _published().column("properties")
        assert column.type == pa.json_()
        assert column.to_pylist() == ["5", "6", None]

    def test_an_all_null_batch_column_against_a_variant_column_casts(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch(properties=pa.nulls(3)))
        column = _published().column("properties")
        assert column.type == pa.json_()
        assert column.null_count == 3

    @patch("millpond.hoglake.metrics")
    def test_invalid_json_lands_as_null_and_is_counted(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        batch = _variant_batch(properties=['{"$browser": "Chrome", "n": 1}', "not json", None])
        assert s.write(batch) == 3
        # One report for the whole prepare, summed over BOTH variant
        # columns: 3 rows x 2 columns = 6 column-rows. properties: 1
        # encoded, 1 invalid, 1 SQL NULL; person_properties (null-filled):
        # 3 SQL NULL.
        rows = {c.kwargs["outcome"]: c for c in mock_metrics.variant_rows_total.labels.call_args_list}
        assert set(rows) == {"encoded", "sql_null", "invalid"}
        inc = mock_metrics.variant_rows_total.labels.return_value.inc
        booked = dict(zip([c.kwargs["outcome"] for c in rows.values()], [c.args[0] for c in inc.call_args_list]))
        assert booked == {"encoded": 1, "sql_null": 4, "invalid": 1}
        mock_metrics.variant_invalid_total.labels.assert_called_once_with(reason="invalid_json")
        mock_metrics.variant_invalid_total.labels.return_value.inc.assert_called_once_with(1)

    @patch("millpond.hoglake.metrics")
    def test_declared_paths_are_booked_by_where_the_value_landed(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        s.write(_variant_batch())
        calls = {
            (c.kwargs["column"], c.kwargs["path"], c.kwargs["outcome"])
            for c in mock_metrics.variant_values_total.labels.call_args_list
        }
        # Row 1 types both leaves; row 2 types $browser and keeps the
        # string `n` in `value` (a fallback: the declaration said int64).
        # Row 3 is SQL NULL and counts nowhere. The root `$` is the object
        # itself, typed on both rows.
        assert ("properties", "$.$browser", "typed") in calls
        assert ("properties", "$.n", "typed") in calls
        assert ("properties", "$.n", "fallback") in calls
        assert ("properties", "$", "typed") in calls
        # Zero counts are not booked, so no series appears for an outcome
        # that did not happen.
        assert ("properties", "$.$browser", "fallback") not in calls
        # The undeclared column has no paths.
        assert not any(column == "person_properties" for column, _p, _o in calls)

    @patch("millpond.hoglake.metrics")
    def test_the_encode_time_is_observed_under_the_codec_label(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        s.write(_variant_batch())
        mock_metrics.variant_encode_seconds.labels.assert_called_once_with(backend=s._variant_backend)
        # `native`, not "one of the two": the `variant-codec` extra is a
        # dependency and the venv has it, and a `python` here is the
        # regression the startup refusal exists for.
        assert s._variant_backend == "native"
        (seconds,) = mock_metrics.variant_encode_seconds.labels.return_value.observe.call_args.args
        assert seconds > 0

    @patch("millpond.hoglake.metrics")
    def test_nothing_variant_is_booked_for_a_table_without_variant_columns(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        s.write(_batch())
        mock_metrics.variant_rows_total.labels.assert_not_called()
        mock_metrics.variant_encode_seconds.labels.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_raise_mode_fails_the_flush_before_anything_is_uploaded(self, mock_metrics):
        s, client, catalog, ns, table = _sink(_cfg(hoglake_variant_on_invalid="raise"), columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        batch = _variant_batch(properties=['{"ok": 1}', "not json", "{}"])
        with pytest.raises(VariantEncodingError) as info:
            s.write(batch, kafka_offsets=(("events", 0, 1, 3),), trigger="size")
        # Names the column, the row in its group and the reason: the
        # operator's whole lead on a poison record.
        assert "properties" in str(info.value)
        assert info.value.reason == "invalid_json"
        # Permanent: a `ValidationError`, and the retry loop must not
        # burn its budget re-encoding the same text.
        assert hoglake.is_retryable(info.value) is False
        # Raised by the encoder before the first upload, so nothing to
        # orphan: the real exception carries uploaded_files=0, and a zero
        # count is not booked.
        assert _orphans(mock_metrics) == []
        catalog.commit_prepared.assert_not_called()
        assert s._prepared is None
        # And nothing was booked as encoded: the report of a prepare that
        # raised may be partial, so it is not read.
        mock_metrics.variant_rows_total.labels.assert_not_called()

    def test_a_not_null_variant_column_is_refused_at_resolve_under_null(self):
        columns = [*_VARIANT_COLUMNS[:3], _col("properties", "variant", 4, 4, nullable=False), _VARIANT_COLUMNS[-1]]
        s, client, catalog, ns, table = _sink(columns=columns)
        with pytest.raises(hoglake.HoglakeSinkError) as info:
            s.write(_variant_batch())
        message = str(info.value)
        assert "properties" in message and "NOT NULL" in message
        assert "MILLPOND_HOGLAKE_VARIANT_ON_INVALID" in message
        assert hoglake.is_retryable(info.value) is False
        # At resolve: no table was cached and nothing was prepared.
        assert s._table is None
        table.prepare_append_tables.assert_not_called()

    def test_a_not_null_variant_column_is_refused_under_raise_too(self):
        # Under `raise` pyhoglake accepts the policy and then raises
        # `sql_null_in_not_null` on the first batch that lacks the key
        # or carries a JSON null — permanently, every attempt: a wedge
        # whose cause is the table's constraint. Refused at resolve with
        # the constraint named, before anything is encoded or uploaded.
        columns = [*_VARIANT_COLUMNS[:3], _col("properties", "variant", 4, 4, nullable=False), _VARIANT_COLUMNS[-1]]
        s, client, catalog, ns, table = _sink(_cfg(hoglake_variant_on_invalid="raise"), columns=columns)
        with pytest.raises(hoglake.HoglakeSinkError) as info:
            s.write(_variant_batch(properties=["{}", "[]", "1"]))
        assert "NOT NULL" in str(info.value) and "sql_null_in_not_null" in str(info.value)
        assert hoglake.is_retryable(info.value) is False
        table.prepare_append_tables.assert_not_called()

    def test_without_the_resolve_check_a_not_null_variant_under_raise_wedges(self):
        # The thing the check above prevents, shown through the real
        # encoder: a NOT NULL variant column, `raise`, and a batch that
        # lacks the key. pyhoglake raises on the null-filled row, as a
        # `ValidationError` the loop calls permanent — so every restart
        # replays the same batch into the same refusal.
        columns = [*_VARIANT_COLUMNS[:3], _col("properties", "variant", 4, 4, nullable=False), _VARIANT_COLUMNS[-1]]
        s, client, catalog, ns, table = _sink(_cfg(hoglake_variant_on_invalid="raise"), columns=columns)
        _wire_real_encode(table)
        batch = _variant_batch().drop_columns(["properties"])
        # pyarrow refuses the cast of a null-filled column to the
        # non-nullable target before pyhoglake's own `sql_null_in_not_null`
        # is reached; either way a ValueError-class refusal the loop
        # calls permanent, on a batch that replays identically.
        with patch.object(s, "_check_variant_columns"), pytest.raises((ValueError, VariantEncodingError)) as info:
            s.write(batch)
        assert hoglake.is_retryable(info.value) is False
        catalog.commit_prepared.assert_not_called()

    def test_a_not_null_variant_column_adopted_later_stops_the_pod(self):
        # The check runs on every adopted shape, not only the first
        # resolve: a column another writer adds under a running pod is
        # seen at the next alter receipt or re-read.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        table.state.columns = (*table.state.columns, _col("extra", "variant", 7, 7, nullable=False))
        with pytest.raises(hoglake.HoglakeSinkError, match="extra"):
            s._adopt_info(table.state)

    def test_variant_columns_are_never_added_by_evolution(self):
        # A new batch column is added as the type the arrow_converter
        # produced (string), whatever its name suggests. Declaring a
        # variant is the setup script's job (D2).
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch(group0_properties=['{"k": 1}'] * 3))
        added = [op.body["column"] for ops_list in [c.args[0] for c in table.alter.call_args_list] for op in ops_list]
        assert [(c["name"], c["type"]) for c in added] == [("group0_properties", "string")]

    def test_the_constructor_refuses_an_unknown_invalid_policy(self):
        with pytest.raises(hoglake.HoglakeSinkError, match="hoglake_variant_on_invalid"):
            _sink(_cfg(hoglake_variant_on_invalid="skip"))

    def test_the_policy_and_the_codec_are_logged_at_startup(self, caplog):
        with caplog.at_level(logging.INFO, logger="millpond.hoglake"):
            s, *_ = _sink(_cfg(hoglake_variant_on_invalid="raise"))
        line = next(r.message for r in caplog.records if "hoglake variant columns" in r.message)
        assert "invalid JSON -> raise" in line
        assert s._variant_backend in line


# The whole of what `_PROPS_DECL` declares, as the paths pyhoglake keys
# `typed`/`fallback`/`variant_null` by: the root object and its two leaves.
_PROPS_PATHS = {"$", "$.$browser", "$.n"}


def _booked(mock_metrics, metric: str, label: str) -> dict:
    """{label value: summed inc} for a labelled counter on a patched
    metrics module. `labels()` and `inc()` are paired by call order,
    which holds because every booking site labels and then increments."""
    m = getattr(mock_metrics, metric)
    keys = [c.kwargs[label] for c in m.labels.call_args_list]
    incs = [c.args[0] for c in m.labels.return_value.inc.call_args_list]
    assert len(keys) == len(incs), f"{metric}: {len(keys)} labels() against {len(incs)} inc()"
    out: dict = {}
    for k, n in zip(keys, incs, strict=True):
        out[k] = out.get(k, 0) + n
    return out


class TestVariantInvalidVectors:
    """The encoder's every refusal, through the sink under `null`: the
    row lands with SQL NULL in that column, every other column intact,
    and the reason is on `variant_invalid_total` in pyhoglake's own
    vocabulary. The verdicts are pyhoglake's (its README D1-D19); what is
    asserted here is that the sink carries them through unchanged."""

    VECTORS = [
        pytest.param('{"a": 1, "a": 2}', "duplicate_key", id="duplicate_key"),
        pytest.param("NaN", "non_finite_number", id="NaN"),
        pytest.param("Infinity", "non_finite_number", id="Infinity"),
        pytest.param("1e400", "non_finite_number", id="1e400"),
        pytest.param("1" + "0" * 39, "integer_out_of_range", id="40-digit-int"),
        pytest.param('{"a":' * 129 + "1" + "}" * 129, "nesting_too_deep", id="depth-129"),
        pytest.param('"\\ud800"', "invalid_unicode", id="lone-surrogate"),
        pytest.param('{"a": 1} trailing', "invalid_json", id="trailing-garbage"),
        pytest.param("not json {", "invalid_json", id="not-json"),
    ]

    @pytest.mark.parametrize(("text", "reason"), VECTORS)
    @patch("millpond.hoglake.metrics")
    def test_the_row_is_nulled_counted_and_the_rest_of_it_lands(self, mock_metrics, text, reason):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        batch = _variant_batch(properties=['{"$browser": "Chrome", "n": 1}', text, '{"n": 2}'])
        assert s.write(batch, kafka_offsets=(("events", 0, 1, 3),)) == 3
        # The other columns of the invalid row are untouched: the group
        # handed to pyhoglake still carries uuid `b` and its team.
        published = _published()
        assert published.column("uuid").to_pylist() == ["a", "b", "c"]
        assert published.column("team_id").to_pylist() == [1, 1, 2]
        rows = _booked(mock_metrics, "variant_rows_total", "outcome")
        # 3 rows x 2 variant columns: properties 2 encoded + 1 invalid;
        # person_properties (null-filled) 3 SQL NULL.
        assert rows == {"encoded": 2, "sql_null": 3, "invalid": 1}
        assert _booked(mock_metrics, "variant_invalid_total", "reason") == {reason: 1}
        # And the metrics module was never asked to label anything the
        # table did not declare.
        for call in mock_metrics.variant_values_total.labels.call_args_list:
            assert call.kwargs["column"] == "properties"
            assert call.kwargs["path"] in _PROPS_PATHS

    @patch("millpond.hoglake.metrics")
    def test_an_empty_string_is_sql_null_not_invalid(self, mock_metrics):
        # "" is not JSON, but a producer that writes "" for "nothing"
        # meant nothing: it lands as SQL NULL, uncounted as invalid, the
        # way millrace reads it. The retype is done before pyhoglake sees
        # the column.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        assert s.write(_variant_batch(properties=['{"n": 1}', "", None])) == 3
        column = _published().column("properties")
        assert column.type == pa.json_()
        assert column.to_pylist() == ['{"n": 1}', None, None]
        rows = _booked(mock_metrics, "variant_rows_total", "outcome")
        assert rows == {"encoded": 1, "sql_null": 5, "invalid": 0}
        mock_metrics.variant_invalid_total.labels.assert_not_called()

    def test_a_text_column_without_an_empty_string_is_passed_through_untouched(self):
        # The "" scan must not cost a copy on the common path: the same
        # buffers reach pyhoglake (see test_the_json_retype_is_zero_copy).
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        batch = _variant_batch()
        s.write(batch)
        before = batch.column("properties").chunk(0).buffers()
        after = _published().column("properties").chunk(0).storage.buffers()
        assert [b.address for b in before if b is not None] == [b.address for b in after if b is not None]

    @patch("millpond.hoglake.metrics")
    def test_non_object_roots_are_fallback_at_the_root_path(self, mock_metrics):
        # The declaration says the root is an object. `[1]`, `5` and `"x"`
        # are valid JSON of another type: encoded, kept in `value`, and
        # counted as `fallback` at `$` — never invalid.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        assert s.write(_variant_batch(properties=["[1]", "5", '"x"'])) == 3
        rows = _booked(mock_metrics, "variant_rows_total", "outcome")
        assert rows == {"encoded": 3, "sql_null": 3, "invalid": 0}
        mock_metrics.variant_invalid_total.labels.assert_not_called()
        values = {
            (c.kwargs["column"], c.kwargs["path"], c.kwargs["outcome"]): n
            for c, n in zip(
                mock_metrics.variant_values_total.labels.call_args_list,
                [c.args[0] for c in mock_metrics.variant_values_total.labels.return_value.inc.call_args_list],
                strict=True,
            )
        }
        assert values == {("properties", "$", "fallback"): 3}

    @patch("millpond.hoglake.metrics")
    def test_the_json_text_null_is_a_variant_null_not_sql_null(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        assert s.write(_variant_batch(properties=["null", "null", None])) == 3
        rows = _booked(mock_metrics, "variant_rows_total", "outcome")
        # Two Variant nulls are ENCODED rows; the absent one is SQL NULL
        # (plus the three null-filled person_properties).
        assert rows == {"encoded": 2, "sql_null": 4, "invalid": 0}
        values = {
            (c.kwargs["path"], c.kwargs["outcome"]) for c in mock_metrics.variant_values_total.labels.call_args_list
        }
        assert values == {("$", "variant_null")}

    @patch("millpond.hoglake.metrics")
    def test_every_label_is_a_declared_path_or_a_vocabulary_word(self, mock_metrics):
        # The label sets are bounded by the TABLE, not the data: paths
        # come from the declaration (plus `$`), reasons from pyhoglake's
        # closed `InvalidReason`. Every vector above, one flush.
        from typing import get_args

        from pyhoglake.variant import InvalidReason

        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        texts = [p.values[0] for p in self.VECTORS] + ['{"$browser": "x", "n": 1, "undeclared": {"k": [1]}}', "null"]
        batch = _variant_batch(
            uuid=[f"u{i}" for i in range(len(texts))],
            event=["e"] * len(texts),
            team_id=[1] * len(texts),
            properties=texts,
        )
        assert s.write(batch) == len(texts)
        reasons = {c.kwargs["reason"] for c in mock_metrics.variant_invalid_total.labels.call_args_list}
        assert reasons and reasons <= set(get_args(InvalidReason))
        for call in mock_metrics.variant_values_total.labels.call_args_list:
            assert call.kwargs["column"] == "properties"
            assert call.kwargs["path"] in _PROPS_PATHS
            assert call.kwargs["outcome"] in {"typed", "fallback", "variant_null"}
        assert set(_booked(mock_metrics, "variant_rows_total", "outcome")) == {"encoded", "sql_null", "invalid"}


class TestVariantAlignment:
    """What `_evolve_and_align` does to a batch column headed for a live
    variant column: text passes, anything else becomes JSON text, and
    none of it is drift."""

    @pytest.mark.parametrize(
        ("values", "expected"),
        [
            pytest.param(
                [{"a": 1, "b": [1, 2]}, {"a": 2, "b": []}, None],
                ['{"a":1,"b":[1,2]}', '{"a":2,"b":[]}', None],
                id="struct",
            ),
            pytest.param([[1, 2], [], None], ["[1,2]", "[]", None], id="list"),
            pytest.param([True, False, None], ["true", "false", None], id="bool"),
            pytest.param([1.5, 2.0, None], ["1.5", "2.0", None], id="float"),
        ],
    )
    @patch("millpond.hoglake.metrics")
    def test_a_non_text_batch_column_is_json_text_not_a_crash(self, mock_metrics, values, expected):
        # `cast(pa.string())` on a struct or list raises
        # ArrowNotImplementedError, which `is_retryable` calls transient:
        # a producer sending objects where text was expected crash-looped
        # the partition on the same batch. Serialized instead, and the
        # real encoder takes every one of them.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        assert s.write(_variant_batch(properties=pa.array(values))) == 3
        column = _published().column("properties")
        assert column.type == pa.json_()
        assert column.to_pylist() == expected
        table.alter.assert_not_called()
        for call in mock_metrics.errors_total.labels.call_args_list:
            assert call.kwargs.get("type") != "schema"
        assert _booked(mock_metrics, "variant_rows_total", "outcome")["invalid"] == 0

    def test_a_large_string_column_with_an_empty_string_keeps_its_type(self):
        # The field written back over the rewritten column must be the
        # column's own type: `string` over a large_string array is an
        # ArrowInvalid the retry loop calls transient.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        texts = pa.chunked_array([pa.array(['{"n": 1}', "", None], pa.large_string())])
        assert s.write(_variant_batch(properties=texts)) == 3
        column = _published().column("properties")
        assert column.type == pa.json_()
        assert column.to_pylist() == ['{"n": 1}', None, None]

    @pytest.mark.parametrize("kind", [pa.string(), pa.large_string()], ids=["string", "large_string"])
    def test_nulling_empty_strings_shares_the_text_buffers(self, kind):
        # Zero-copy: only the validity bitmap is new; the offsets and the
        # data buffers are the input's own, at the same addresses — also
        # for a sliced chunk, whose offset the bitmap has to honour.
        values = pa.array(['{"a": 1}', "", None, "", '{"b": 2}', "x"], kind)
        for chunk in (values, values.slice(1, 4)):
            out = hoglake._null_empty_strings(chunk)
            assert out.type == kind
            assert out.to_pylist() == [None if v == "" else v for v in chunk.to_pylist()]
            before, after = chunk.buffers(), out.buffers()
            assert after[1].address == before[1].address and after[2].address == before[2].address
            assert after[0] is not None and (before[0] is None or after[0].address != before[0].address)
        column = pa.chunked_array([values, values.slice(2)], kind)
        out = hoglake._json_text_column(column)
        assert out.type == kind
        assert [c.buffers()[2].address for c in out.chunks] == [c.buffers()[2].address for c in column.chunks]

    def test_a_float_column_keeps_its_point_so_a_double_leaf_is_typed(self):
        # pyarrow's cast renders 2.0 as `2`, an integer to the encoder,
        # which a declared double cannot take (fallback). Serialized as
        # `2.0`, both rows land in the typed leaf; NaN is the literal the
        # encoder refuses, counted, SQL NULL.
        columns = [*_VARIANT_COLUMNS, _col("ratio", "variant", 7, 7, type_params={"shredding": {"type": "double"}})]
        s, client, catalog, ns, table = _sink(columns=columns)
        _wire_real_encode(table)
        with patch("millpond.hoglake.metrics") as mock_metrics:
            assert s.write(_variant_batch(ratio=pa.array([2.0, 1.5, float("nan")], pa.float64()))) == 3
        assert _published().column("ratio").to_pylist() == ["2.0", "1.5", "NaN"]
        values = {
            (c.kwargs["column"], c.kwargs["path"], c.kwargs["outcome"]): n
            for c, n in zip(
                mock_metrics.variant_values_total.labels.call_args_list,
                [c.args[0] for c in mock_metrics.variant_values_total.labels.return_value.inc.call_args_list],
                strict=True,
            )
        }
        assert values[("ratio", "$", "typed")] == 2
        assert ("ratio", "$", "fallback") not in values
        assert _booked(mock_metrics, "variant_invalid_total", "reason") == {"non_finite_number": 1}

    def test_a_timestamp_batch_column_is_a_json_string(self):
        # pyarrow's own cast would give `2026-01-01 00:00:00`, which is
        # not JSON; orjson gives the ISO string, quoted, which is.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        stamps = pa.array([datetime(2026, 1, 1, tzinfo=UTC), None, datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)])
        s.write(_variant_batch(properties=stamps))
        assert _published().column("properties").to_pylist() == [
            '"2026-01-01T00:00:00+00:00"',
            None,
            '"2026-01-02T03:04:05+00:00"',
        ]

    @patch("millpond.hoglake.metrics")
    def test_type_drift_across_flushes_lands_without_alter_or_errors(self, mock_metrics):
        # The same source as text, then as a bare integer for every row,
        # then all-null: three flushes, three shapes, no DDL, no
        # errors_total, every row encoded or SQL NULL.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        assert s.write(_variant_batch()) == 3
        assert s.write(_variant_batch(properties=[1, 2, 3])) == 3
        assert s.write(_variant_batch(properties=pa.nulls(3))) == 3
        table.alter.assert_not_called()
        for call in mock_metrics.errors_total.labels.call_args_list:
            assert call.kwargs.get("type") != "schema"
        rows = _booked(mock_metrics, "variant_rows_total", "outcome")
        assert rows["invalid"] == 0
        assert rows["encoded"] + rows["sql_null"] == 9 * 2
        assert _published().column("properties").type == pa.json_()

    def test_mixed_variant_and_typed_columns_on_an_unpartitioned_table(self):
        # MILLPOND_TYPED_COLUMNS=timestamp:timestamptz beside the variant
        # columns, on a table with no partition spec: one group, no
        # partition values, the typed column cast and the variant column
        # retyped, in the one prepared payload.
        columns = [*_VARIANT_COLUMNS[:5], _col("timestamp", "timestamptz", 6, 6), _VARIANT_COLUMNS[-1]]
        s, client, catalog, ns, table = _sink(_cfg(typed_columns=(("timestamp", "timestamptz"),)), columns=columns)
        _wire_real_encode(table)
        batch = coerce_typed_columns(
            _variant_batch(timestamp=["2026-09-17 12:00:00.123", "2026-09-17 12:00:01", "2026-09-17 12:00:02"]),
            (("timestamp", "timestamptz"),),
        )
        assert s.write(batch) == 3
        groups = _groups()
        assert len(groups) == 1 and groups[0][0] is None
        published = _published()
        assert published.schema.field("properties").type == pa.json_()
        assert published.schema.field("person_properties").type == pa.json_()
        assert published.schema.field("timestamp").type == pa.timestamp("us", tz="UTC")
        assert published.column("timestamp").null_count == 0

    def test_a_table_without_variant_columns_prepares_the_same_payload_as_before(self):
        # The golden: for a destination with no variant column the schema
        # the sink casts to is byte-identical to origin/main's
        # `columns_to_arrow_schema(info.columns)` (the `variant="json"`
        # form changes nothing when there is nothing to change), and the
        # group handed to pyhoglake is the batch.
        from pyhoglake.types import columns_to_arrow_schema

        s, client, catalog, ns, table = _sink()
        batch = _batch()
        s.write(batch)
        published = _published()
        assert columns_to_arrow_schema(_EVENTS_COLUMNS, variant="json") == columns_to_arrow_schema(_EVENTS_COLUMNS)
        assert published.schema == columns_to_arrow_schema(_EVENTS_COLUMNS)
        for name in batch.schema.names:
            assert published.column(name).to_pylist() == batch.column(name).to_pylist()
        # What DID change on the call, deliberately: the policy and a
        # report ride along on every prepare, harmless to a table that
        # has nothing to encode.
        kwargs = _prepare_kwargs(table)
        assert kwargs["variant_on_invalid"] == "null"
        assert isinstance(kwargs["variant_report"], VariantReport)


class TestVariantBookkeeping:
    """When the variant metrics are booked, and what happens when the
    booking itself fails."""

    OFFSETS = (("events", 0, 30, 32),)
    DDL = DdlSinceReadSnapshotError(
        "ddl_since_read_snapshot",
        status_code=409,
        detail="concurrent DDL since snapshot 41 on table(s): analytics.events",
        tables=("analytics.events",),
        read_snapshot=41,
    )

    @patch("millpond.hoglake.metrics")
    def test_a_rebuild_after_a_ddl_refusal_books_the_rows_once(self, mock_metrics):
        # The commit is refused, the payload discarded, the retry
        # re-encodes the same rows: two prepares, two reports, ONE
        # booking — rows x columns, not twice that.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        catalog.commit_prepared.side_effect = [self.DDL, MagicMock(snapshot_id=8, schema_version=1)]
        with pytest.raises(hoglake.HoglakeSinkError):
            s.write(_variant_batch(), kafka_offsets=self.OFFSETS)
        # Nothing booked for the refused attempt: its rows did not land.
        mock_metrics.variant_rows_total.labels.assert_not_called()
        s.reset_caches()
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS) == 3
        assert table.prepare_append_tables.call_count == 2
        rows = _booked(mock_metrics, "variant_rows_total", "outcome")
        assert sum(rows.values()) == 3 * 2
        # properties: 2 encoded + 1 absent; person_properties: 3 null-filled.
        assert rows == {"encoded": 2, "sql_null": 4, "invalid": 0}
        # The ENCODE was spent twice, and is booked twice: it is a cost
        # of the attempt, not a description of the rows.
        assert mock_metrics.variant_encode_seconds.labels.return_value.observe.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_a_permanently_refused_commit_books_no_rows(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        catalog.commit_prepared.side_effect = ValidationError("bad", status_code=422, detail="refused")
        with pytest.raises(ValidationError):
            s.write(_variant_batch(), kafka_offsets=self.OFFSETS)
        mock_metrics.variant_rows_total.labels.assert_not_called()
        mock_metrics.variant_values_total.labels.assert_not_called()
        assert s._prepared is None and s._prepared_variant is None

    @patch("millpond.hoglake.metrics")
    def test_a_commit_answered_from_a_receipt_books_the_rows_once(self, mock_metrics):
        # The rows are in the lake under this key, put there by a process
        # that died before it could book them: this process books them
        # (and claims none on records_written_total, as before).
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        catalog.commit_prepared.side_effect = ValidationError(
            "reused", status_code=422, detail=f"{hoglake._REUSED_KEY_MARKER}: idempotency key already used"
        )
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS) == 0
        assert sum(_booked(mock_metrics, "variant_rows_total", "outcome").values()) == 3 * 2
        mock_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="already_published")

    @patch("millpond.hoglake.metrics")
    def test_a_metrics_failure_after_the_upload_neither_orphans_nor_fails_the_flush(self, mock_metrics, caplog):
        # The booking runs after the objects are uploaded. If it raises,
        # the flush must still carry its payload to the commit — a raise
        # here used to leave the uploads with no payload, no orphan count
        # and a "transient" TypeError for the retry loop to burn on.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        mock_metrics.variant_encode_seconds.labels.side_effect = TypeError("metrics broke")
        mock_metrics.variant_rows_total.labels.side_effect = TypeError("metrics broke")
        with caplog.at_level(logging.ERROR, logger="millpond.hoglake"):
            assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS) == 3
        catalog.commit_prepared.assert_called_once()
        assert _orphans(mock_metrics) == []
        assert s._prepared is None
        assert sum(1 for r in caplog.records if "Could not book the variant" in r.message) == 2

    def test_the_invalid_row_warning_names_the_uuid_partition_and_offsets(self, caplog):
        # Row 1 of a 3-row batch, over two partition groups, invalid.
        # The report says "row N of its group"; the line says WHICH row.
        s, client, catalog, ns, table = _sink(
            _cfg(hoglake_partition_by=(("team_id", "identity", None),)),
            columns=_VARIANT_COLUMNS,
            partition_spec=_spec(("team_id", "identity")),
        )
        _wire_real_encode(table)
        batch = _variant_batch(properties=['{"n": 1}', '{"n": 2}', "not json"], team_id=[1, 2, 2])
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            s.write(batch, kafka_offsets=(("events", 0, 10, 11), ("events", 3, 7, 7)))
        line = next(r.message for r in caplog.records if "Variant encode nulled" in r.message)
        assert "uuid='c'" in line
        assert "partition=['2']" in line
        assert "invalid_json" in line
        assert "events[0]:10-11, events[3]:7-7" in line

    @patch("millpond.hoglake.metrics")
    def test_pyhoglakes_codec_counters_are_mirrored_by_delta(self, mock_metrics):
        # The silent-Python signal: `auto` routed a call to Python, which
        # pyhoglake counts per process and the sink mirrors as a
        # difference after every prepare. Every label set is primed at
        # zero when the sink is built.
        from collections import Counter

        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        routed = mock_metrics.variant_codec_routed_to_python_total
        primed = {(c.kwargs["op"], c.kwargs["reason"]) for c in routed.labels.call_args_list}
        assert primed == set(hoglake._CODEC_ROUTED)
        assert {c.kwargs["reason"] for c in mock_metrics.variant_codec_fallback_total.labels.call_args_list} == set(
            hoglake._CODEC_ENCODE_REASONS
        )
        mock_metrics.variant_codec_info.labels.assert_called_once_with(backend="native")
        mock_metrics.variant_codec_info.labels.return_value.set.assert_called_once_with(1)
        routed.reset_mock()
        with (
            patch("pyhoglake._variant_backend.ROUTED", Counter({("encode", "plan"): 2})),
            patch("pyhoglake._variant_backend.ENCODE_FALLBACKS", Counter({"panic": 1})),
            patch("pyhoglake._variant_backend.SHADOWED", Counter({"calls": 4, "rows": 40})),
        ):
            s._codec_counts.sync()
            s._codec_counts.sync()  # idempotent: the same totals book nothing more
        routed.labels.assert_called_with(op="encode", reason="plan")
        assert [c.args for c in routed.labels.return_value.inc.call_args_list] == [(2,)]
        fallback = mock_metrics.variant_codec_fallback_total
        assert [c.args for c in fallback.labels.return_value.inc.call_args_list if c.args != (0,)] == [(1,)]
        assert [c.args for c in mock_metrics.variant_shadow_calls_total.inc.call_args_list if c.args != (0,)] == [(4,)]
        assert [c.args for c in mock_metrics.variant_shadow_rows_total.inc.call_args_list if c.args != (0,)] == [(40,)]

    @patch("millpond.hoglake.metrics")
    def test_a_report_with_shadow_time_and_bounded_rows_books_them(self, mock_metrics):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        report = VariantReport(rows=10, encode_seconds=0.5, shadow_seconds=0.25, recursion_bound_rows=3)
        s._observe_variant_encode(report)
        mock_metrics.variant_shadow_seconds_total.inc.assert_called_once_with(0.25)
        mock_metrics.variant_codec_recursion_bound_rows_total.inc.assert_called_once_with(3)
        mock_metrics.variant_encode_seconds.labels.return_value.observe.assert_called_once_with(0.5)

    @patch("millpond.hoglake.metrics")
    def test_a_report_of_nothing_observes_no_encode_time(self, mock_metrics):
        # A prepare that failed before any group was encoded: no rows, no
        # 0 s observation pulling the histogram down.
        s, *_ = _sink(columns=_VARIANT_COLUMNS)
        s._observe_variant_encode(VariantReport())
        mock_metrics.variant_encode_seconds.labels.assert_not_called()


# A second declaration for `properties`: one more field, and `n` retyped
# from int64 to string, so the two footers differ in BOTH leaf count and a
# leaf's physical type. The leaf set alone would also tell `_PROPS_DECL`
# from `None` (unshredded), which is what the clear-then-set test needs.
_PROPS_DECL_2 = {
    "type": "object",
    "fields": [
        {"name": "$browser", "type": "string"},
        {"name": "n", "type": "string"},
        {"name": "$os", "type": "string"},
    ],
}


def _shredded_leaves(decl: dict | None) -> set[str]:
    """The parquet leaf paths pyhoglake writes under a top-level variant
    column declared `decl` (an object of scalars, or unshredded)."""
    leaves = {"metadata", "value"}
    for field in (decl or {}).get("fields", ()):
        leaves |= {f"typed_value.{field['name']}.value", f"typed_value.{field['name']}.typed_value"}
    return leaves


def _leaves(parquet: pq.ParquetFile, column: str) -> dict[str, str]:
    """{leaf path below `column`: physical type} off a file's footer."""
    out = {}
    for i in range(len(parquet.schema)):
        leaf = parquet.schema.column(i)
        if leaf.path.startswith(column + "."):
            out[leaf.path[len(column) + 1 :]] = leaf.physical_type
    return out


class _LiveTable:
    """The server and pyhoglake's WRITE handle, in miniature, for the
    declaration-change tests.

    What the stock fakes cannot express: pyhoglake encodes each variant
    column with the declaration in ITS OWN cached columns (`Table._info`,
    seeded by the resolve, refreshed by `Table.info()`, dropped on a
    `re_prepare` refusal) and sends that cache's `read_snapshot` as the
    commit's conflict basis; the server refuses a basis older than the
    last DDL as `ddl_since_read_snapshot`. `_wire_real_encode` encodes
    with the LIVE columns, which is right while nothing changes and hides
    exactly the staleness these tests are about. So:

    * `alter_declaration` and `alter_partition_spec` are the DDL: each
      changes the live state and mints a snapshot;
    * `ns.table()` and `table.info()` refresh the handle's view from the
      live state (`Namespace.table` builds the Table from a GET;
      `Table.info` adopts);
    * `prepare_append_tables` runs the real `write_part` with the
      HANDLE's columns (re-read first only when the handle's cache was
      dropped, as `_prepared_read` does), keeps every footer, and stamps
      the handle's `read_snapshot` on the payload;
    * `commit_prepared` refuses a basis below the last DDL and drops the
      handle's cache on that refusal, as `Catalog._commit` does;
    * `peek_handle()` is a SEPARATE handle onto the same live state, the
      way the peek's own client gives it one: reading through it moves
      nothing on the write handle.

    Not modelled: pyhoglake's own half-retention expiry of the handle
    cache (`_cache_is_usable`). Every test here runs inside one such
    window, so the handle's view moves only on a resolve, an `info()`
    read, or a refusal.
    """

    def __init__(self, table, catalog, ns) -> None:
        self.table, self.catalog = table, catalog
        self.head = 41
        self.ddl_snapshot = 40
        self.handle_columns: tuple | None = None
        self.handle_snapshot: int | None = None
        self.handle_reads = 0
        self.footers: list[list[pq.ParquetFile]] = []
        self.before_commit = None
        self._fake_prepare = table.prepare_append_tables.side_effect

        def resolve(_name):
            self._refresh_handle()
            return table

        ns.table.side_effect = resolve
        table.info.side_effect = _guarded_info(self._read)
        table.prepare_append_tables.side_effect = self._prepare
        catalog.commit_prepared.side_effect = self._commit

    # -- the server ---------------------------------------------------------

    def alter_declaration(self, decl: dict | None) -> None:
        params = None if decl is None else {"shredding": decl}
        columns = tuple(
            _col(c.name, c.type, c.field_id, c.ordinal, type_params=params) if c.name == "properties" else c
            for c in self.table.state.columns
        )
        self.table.state.columns = columns
        self.table.columns = columns
        self.head += 1
        self.ddl_snapshot = self.head

    def alter_partition_spec(self, spec) -> None:
        """An operator's `set_partition_spec` (millpond never re-specs a
        specced table), or another pod's recovery declaration on an
        unspecced one."""
        self.table.state.partition_spec = spec
        self.head += 1
        self.ddl_snapshot = self.head

    def peek_handle(self) -> MagicMock:
        peek = MagicMock()
        peek.info.side_effect = _guarded_info(self._snapshot)
        return peek

    # -- pyhoglake's write handle -------------------------------------------

    def _refresh_handle(self) -> None:
        self.handle_columns = self.table.state.columns
        self.handle_snapshot = self.head
        self.handle_reads += 1

    def _read(self):
        self._refresh_handle()
        return self._snapshot()

    def _snapshot(self):
        """A read answers a COPY of the live state, as a real `TableInfo`
        (frozen) does: a shape the sink cached off one read must not move
        with the DDL that lands after it, or these tests could not tell a
        stale cache from a fresh one."""
        return replace(self.table.state)

    def _prepare(self, groups, *, idempotency_key, expected_table_uuid=None, **kwargs):
        if self.handle_columns is None:
            self._refresh_handle()
        options = parquet_write_options(kwargs.get("compression"), kwargs.get("compression_level"))
        footers = []
        for part, _values in groups:
            written = write_part(
                part,
                self.handle_columns,
                write_options=options,
                variant_on_invalid=kwargs["variant_on_invalid"],
                variant_report=kwargs["variant_report"],
            )
            footers.append(pq.ParquetFile(pa.BufferReader(written.body)))
        self.footers.append(footers)
        payload = self._fake_prepare(
            groups, idempotency_key=idempotency_key, expected_table_uuid=expected_table_uuid, **kwargs
        )
        payload["read_snapshot"] = self.handle_snapshot
        return payload

    def _commit(self, payload, table=None):
        if self.before_commit is not None:
            hook, self.before_commit = self.before_commit, None
            hook()
        if self.ddl_snapshot > payload["read_snapshot"]:
            self.handle_columns = None
            self.handle_snapshot = None
            raise DdlSinceReadSnapshotError(
                "ddl_since_read_snapshot",
                status_code=409,
                detail=f"concurrent DDL since snapshot {payload['read_snapshot']} on table(s): analytics.events",
                tables=("analytics.events",),
                read_snapshot=payload["read_snapshot"],
            )
        self.head += 1
        return MagicMock(snapshot_id=self.head, schema_version=1)


class TestVariantDeclarationChange:
    """hoglake's `set_variant_shredding` changes a VARIANT column's
    `type_params.shredding` under a running pod. millpond declares no
    shredding of its own: the layout each file is written in is whatever
    declaration pyhoglake's `write_part` finds in the columns it encodes
    with, which are the WRITE HANDLE's cached columns. These prove the
    change reaches the files mid-stream — through the TTL re-read, through
    the server's `ddl_since_read_snapshot` refusal and the rebuild, and
    through the peek's separate handle — and that nothing keeps encoding
    under the old declaration past the TTL."""

    OFFSETS = [(("events", 0, 10 * i, 10 * i + 2),) for i in range(4)]
    VARIANT = frozenset({"properties", "person_properties"})

    def _live(self, cfg=None, **kw):
        s, client, catalog, ns, table = _sink(cfg, columns=_VARIANT_COLUMNS, **kw)
        return s, _LiveTable(table, catalog, ns), catalog, table

    @staticmethod
    def _expire(s) -> None:
        s._live_info_read_at -= s._live_info_ttl_s() + 1

    @patch("millpond.hoglake.metrics")
    def test_a_declaration_changed_between_flushes_is_encoded_after_the_ttl_re_read(self, mock_metrics):
        # D1 on the first flush; the alter lands; the TTL passes; the next
        # flush re-reads through the write handle and its files carry D2.
        # Asserted on the footer pyhoglake wrote, not on the sink's cache.
        s, live, catalog, table = self._live()
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[0]) == 3
        [first] = live.footers[0]
        assert set(_leaves(first, "properties")) == _shredded_leaves(_PROPS_DECL)
        assert _leaves(first, "properties")["typed_value.n.typed_value"] == "INT64"

        live.alter_declaration(_PROPS_DECL_2)
        self._expire(s)
        table.info.reset_mock()
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[1]) == 3
        assert table.info.call_count == 1, "the TTL re-read, through the write handle"
        [second] = live.footers[1]
        assert set(_leaves(second, "properties")) == _shredded_leaves(_PROPS_DECL_2)
        assert _leaves(second, "properties")["typed_value.n.typed_value"] == "BYTE_ARRAY"
        # Both committed first time: the re-read moved the basis past the
        # alter, so the server had nothing to refuse and nothing was
        # orphaned.
        assert catalog.commit_prepared.call_count == 2
        assert _orphans(mock_metrics) == []
        # The sink's own copy agrees with what was written.
        assert s._live_columns["properties"].type_params == {"shredding": _PROPS_DECL_2}

    @patch("millpond.hoglake.metrics")
    def test_a_change_inside_the_ttl_is_refused_once_and_the_rebuild_encodes_the_new_declaration(self, mock_metrics):
        # No re-read yet: the write handle still holds D1 and the basis
        # from before the alter. The file is encoded under D1, the server
        # refuses the commit, the payload is abandoned (orphans counted),
        # and the retry rebuilds — against a fresh read on both sides —
        # under D2.
        s, live, catalog, table = self._live()
        s.write(_variant_batch(), kafka_offsets=self.OFFSETS[0])
        live.alter_declaration(_PROPS_DECL_2)
        with pytest.raises(hoglake.HoglakeSinkError, match="changed while this flush was in flight") as refused:
            s.write(_variant_batch(), kafka_offsets=self.OFFSETS[1])
        assert hoglake.is_retryable(refused.value)
        [stale] = live.footers[1]
        assert set(_leaves(stale, "properties")) == _shredded_leaves(_PROPS_DECL), "the refused file was D1"
        assert _orphans(mock_metrics) == [("ddl_since_read_snapshot", 1)]
        assert s._prepared is None and s._live_info is None
        s.reset_caches()  # what main.py's retry loop does between attempts
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[1]) == 3
        [rebuilt] = live.footers[2]
        assert set(_leaves(rebuilt, "properties")) == _shredded_leaves(_PROPS_DECL_2)
        assert catalog.commit_prepared.call_count == 3
        assert _orphans(mock_metrics) == [("ddl_since_read_snapshot", 1)]

    @patch("millpond.hoglake.metrics")
    def test_a_change_between_prepare_and_commit_rebuilds_under_the_new_declaration_and_books_once(self, mock_metrics):
        # Partitioned, so the refused payload is a two-file fanout and the
        # orphan count has something to be wrong about.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, live, catalog, table = self._live(cfg, partition_spec=_spec(("team_id", "identity")))
        # Row 0 carries `$os`, a path only D2 declares, and `n` as an
        # int, which D1 types and D2 (n: string) sends to `value`.
        batch = _variant_batch(
            properties=['{"$browser": "Chrome", "n": 1, "$os": "mac"}', '{"$browser": "Safari", "n": "x"}', None]
        )
        live.before_commit = lambda: live.alter_declaration(_PROPS_DECL_2)
        with pytest.raises(hoglake.HoglakeSinkError, match="changed while this flush was in flight"):
            s.write(batch, kafka_offsets=self.OFFSETS[0])
        refused = catalog.commit_prepared.call_args.args[0]
        uploaded = [f["path"] for f in refused["appends"][0]["files"]]
        assert len(uploaded) == 2
        assert all(set(_leaves(f, "properties")) == _shredded_leaves(_PROPS_DECL) for f in live.footers[0])
        # Every uploaded file of the refused payload is an orphan, by
        # path, under the refusal's reason — none unaccounted.
        assert _orphans(mock_metrics) == [("ddl_since_read_snapshot", 2)]
        assert sorted(mock_metrics.hoglake_orphaned_files_total.labels.call_args.kwargs.items()) == [
            ("reason", "ddl_since_read_snapshot")
        ]
        # Nothing published, nothing booked for it (Part 1 bookkeeping).
        mock_metrics.variant_rows_total.labels.assert_not_called()
        mock_metrics.hoglake_files_written_total.inc.assert_not_called()

        s.reset_caches()
        assert s.write(batch, kafka_offsets=self.OFFSETS[0]) == 3
        assert all(set(_leaves(f, "properties")) == _shredded_leaves(_PROPS_DECL_2) for f in live.footers[1])
        assert table.prepare_append_tables.call_count == 2
        # Rows booked ONCE, for the payload that published: 3 rows x 2
        # variant columns. The encode's cost was spent twice and is booked
        # twice, by design.
        rows = _booked(mock_metrics, "variant_rows_total", "outcome")
        assert sum(rows.values()) == 3 * 2
        assert rows == {"encoded": 2, "sql_null": 4, "invalid": 0}
        assert mock_metrics.variant_encode_seconds.labels.return_value.observe.call_count == 2
        mock_metrics.hoglake_files_written_total.inc.assert_called_once_with(2)
        # The per-path fit is booked once too, and it is D2's view of the
        # rows: `$.$os` exists, and the int `n` is a fallback under
        # `n: string` where D1 would have typed it.
        values = {
            (c.kwargs["path"], c.kwargs["outcome"]): n
            for c, n in zip(
                mock_metrics.variant_values_total.labels.call_args_list,
                [c.args[0] for c in mock_metrics.variant_values_total.labels.return_value.inc.call_args_list],
                strict=True,
            )
        }
        assert values == {
            ("$", "typed"): 2,
            ("$.$browser", "typed"): 2,
            ("$.n", "typed"): 1,
            ("$.n", "fallback"): 1,
            ("$.$os", "typed"): 1,
        }
        assert _orphans(mock_metrics) == [("ddl_since_read_snapshot", 2)]

    @patch("millpond.hoglake.metrics")
    def test_the_peek_adopting_a_changed_declaration_re_reads_through_the_write_handle_once(self, mock_metrics):
        # main.py asks `json_text_columns()` before every conversion, so
        # past the TTL it is the PEEK that refreshes the sink's cache —
        # through its own handle. The write handle's pyhoglake cache is
        # not moved by that, and the next flush would encode D1 with a
        # pre-alter basis: refused at the commit, after the upload. The
        # sink notices (`_write_handle_behind`) and spends one read
        # through the write handle instead.
        s, live, catalog, table = self._live()
        s.write(_variant_batch(), kafka_offsets=self.OFFSETS[0])
        live.alter_declaration(_PROPS_DECL_2)
        # The peek's own handle, as its own client would resolve it.
        s._peek_catalog = MagicMock()
        s._peek_table = live.peek_handle()
        self._expire(s)
        table.info.reset_mock()
        handle_columns_before = live.handle_columns

        # The peek: same NAMES, the cached shape carries D2, the write
        # handle untouched.
        assert s.json_text_columns() == self.VARIANT
        assert s._live_columns["properties"].type_params == {"shredding": _PROPS_DECL_2}
        assert s._live_info_is_fresh()
        assert table.info.call_count == 0
        assert live.handle_columns is handle_columns_before
        assert s._write_handle_behind is True

        # The write: one read through the write handle, encoded under
        # D2, committed first time.
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[1]) == 3
        assert table.info.call_count == 1
        assert s._write_handle_behind is False
        [second] = live.footers[1]
        assert set(_leaves(second, "properties")) == _shredded_leaves(_PROPS_DECL_2)
        assert catalog.commit_prepared.call_count == 2
        assert _orphans(mock_metrics) == []

        # Steady state again: within the TTL neither the hook nor the
        # flush reads.
        assert s.json_text_columns() == self.VARIANT
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[2]) == 3
        assert table.info.call_count == 1
        assert s._peek_table.info.call_count == 1

    def test_a_peek_before_the_first_write_is_re_read_at_the_resolve_through_the_write_handle(self):
        # `_write_handle_behind` only fires once a write handle exists.
        # Before the first write the resolve does not trust the peek's
        # shape either: it re-adopts from its own `info()` through the
        # handle it just resolved, so the layout the flush is computed
        # under and the layout pyhoglake encodes under come from the same
        # read, however fresh the peek's copy is.
        s, live, catalog, table = self._live()
        s._peek_catalog = MagicMock()
        s._peek_table = live.peek_handle()
        assert s.json_text_columns() == self.VARIANT
        assert s._write_handle_behind is False
        assert s._live_columns["properties"].type_params == {"shredding": _PROPS_DECL}
        # The DDL lands between the peek and the first flush.
        live.alter_declaration(_PROPS_DECL_2)
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[0]) == 3
        assert table.info.call_count == 1, "the resolve's own read, through the write handle"
        assert s._live_info.columns == live.handle_columns
        assert s._live_columns["properties"].type_params == {"shredding": _PROPS_DECL_2}
        [first] = live.footers[0]
        assert set(_leaves(first, "properties")) == _shredded_leaves(_PROPS_DECL_2)
        assert catalog.commit_prepared.call_count == 1

    def test_a_peek_before_the_first_resolve_does_not_decide_the_layout_the_flush_is_written_under(self):
        # The peek adopts identity(team_id), which config matches. An
        # operator re-specs the table to bucket(team_id, 16) before the
        # first flush. The resolve's own GET sees the bucket spec and
        # pyhoglake will encode under it; if the fanout kept computing
        # under the peek's identity spec, this pod would commit one flush
        # of identity values under a bucket spec with a post-alter basis
        # the server accepts — mis-pruned forever — and the "a pod that
        # disagrees with the table it writes to stops" rule would fire one
        # flush late, on the next peek. It has to fire here, before any
        # group is encoded.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, live, catalog, table = self._live(cfg, partition_spec=_spec(("team_id", "identity")))
        assert s.json_text_columns() == self.VARIANT
        assert s._live_info_is_fresh()
        live.alter_partition_spec(_spec(("team_id", "bucket", 16)))
        with pytest.raises(hoglake.HoglakeSinkError, match="does not match HOGLAKE_PARTITION_BY"):
            s.write(_variant_batch(), kafka_offsets=self.OFFSETS[0])
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()
        # The resolve failed, so nothing is cached for the retry to trust.
        assert s._table is None

    def test_a_spec_declared_between_the_peek_and_the_resolve_is_not_declared_again(self):
        # The create-then-alter window under a fleet: the table exists
        # unspecced, this pod's peek sees it so, and another pod's
        # recovery declares the configured spec before this pod's first
        # flush. The resolve reads the declared spec and has nothing to
        # recover; trusting the peek's unspecced shape would issue a
        # second, redundant DDL for a layout the table already carries.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, live, catalog, table = self._live(cfg)
        assert s.json_text_columns() == self.VARIANT
        live.alter_partition_spec(_spec(("team_id", "identity")))
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[0]) == 3
        table.alter.assert_not_called()
        groups = table.prepare_append_tables.call_args.args[0]
        assert sorted(values for _part, values in groups) == [("1",), ("2",)]
        assert s._live_info.partition_spec == live.table.state.partition_spec
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_a_declaration_cleared_to_unshredded_and_set_again(self, mock_metrics):
        # D1 -> null (metadata + value only, no typed_value subtree) ->
        # D2, one TTL re-read each. The column stays a variant column
        # throughout, so the hook's answer never moves; only the files do.
        s, live, catalog, table = self._live()
        assert s.json_text_columns() == self.VARIANT
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[0]) == 3

        live.alter_declaration(None)
        self._expire(s)
        assert s.json_text_columns() == self.VARIANT
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[1]) == 3
        [unshredded] = live.footers[1]
        assert set(_leaves(unshredded, "properties")) == {"metadata", "value"}
        assert s._live_columns["properties"].type_params is None

        live.alter_declaration(_PROPS_DECL_2)
        self._expire(s)
        assert s.json_text_columns() == self.VARIANT
        assert s.write(_variant_batch(), kafka_offsets=self.OFFSETS[2]) == 3
        [reshredded] = live.footers[2]
        assert set(_leaves(reshredded, "properties")) == _shredded_leaves(_PROPS_DECL_2)

        assert [set(_leaves(f[0], "properties")) for f in live.footers] == [
            _shredded_leaves(_PROPS_DECL),
            {"metadata", "value"},
            _shredded_leaves(_PROPS_DECL_2),
        ]
        assert catalog.commit_prepared.call_count == 3
        assert _orphans(mock_metrics) == []


class TestVariantCodecGuards:
    """A Python codec refuses a VARIANT table at resolve (not a string-only
    one, and not at startup); a `native` refusal from the encoder is
    permanent."""

    def test_a_python_codec_refuses_a_variant_table_at_resolve(self):
        with patch("millpond.hoglake._variant_backend_label", return_value="python"):
            s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        with pytest.raises(hoglake.HoglakeSinkError) as info:
            s.write(_variant_batch())
        message = str(info.value)
        assert "MILLPOND_ALLOW_PYTHON_VARIANT_CODEC=true" in message
        assert "properties" in message and "person_properties" in message
        assert hoglake.is_retryable(info.value) is False
        # At resolve: nothing encoded, nothing uploaded, no table claimed.
        table.prepare_append_tables.assert_not_called()
        assert s._table is None

    def test_a_python_codec_does_not_touch_a_string_only_table(self):
        # No variant column, nothing to encode: the pod runs, labelled.
        with patch("millpond.hoglake._variant_backend_label", return_value="python"):
            s, client, catalog, ns, table = _sink()
        assert s._variant_backend == "python"
        assert s.write(_batch()) == 1

    def test_a_variant_column_adopted_later_stops_a_python_codec_pod(self):
        # Same rule as the NOT NULL check: every adopted shape is checked,
        # so a table that GAINS a variant column under a running Python
        # pod stops it at the next alter receipt or TTL re-read.
        with patch("millpond.hoglake._variant_backend_label", return_value="python"):
            s, client, catalog, ns, table = _sink()
        s.write(_batch())
        table.state.columns = (*table.state.columns, _col("extra", "variant", 7, 7))
        with pytest.raises(hoglake.HoglakeSinkError, match="extra"):
            s._adopt_info(table.state)

    def test_an_allowed_python_codec_writes_a_variant_table_and_is_labelled(self, caplog):
        with (
            patch("millpond.hoglake._variant_backend_label", return_value="python"),
            caplog.at_level(logging.INFO, logger="millpond.hoglake"),
        ):
            cfg = _cfg(hoglake_allow_python_variant_codec=True)
            s, client, catalog, ns, table = _sink(cfg, columns=_VARIANT_COLUMNS)
        assert s._variant_backend == "python"
        assert s.write(_variant_batch()) == 3
        line = next(r.message for r in caplog.records if "hoglake variant columns" in r.message)
        assert "codec: python" in line and "MILLPOND_ALLOW_PYTHON_VARIANT_CODEC=true" in line

    def test_an_unknown_codec_is_a_label_not_a_refusal(self):
        with patch("millpond.hoglake._variant_backend_label", return_value="unknown"):
            s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        assert s._variant_backend == "unknown"
        assert s.write(_variant_batch()) == 3

    @patch("millpond.hoglake.metrics")
    def test_a_native_codec_refusal_from_prepare_is_permanent(self, mock_metrics):
        # PYHOGLAKE_VARIANT_CODEC=native with no wheel (or a plan it does
        # not take): pyhoglake raises a bare RuntimeError, which
        # `is_retryable` would call transient and burn the ladder on.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        refusal = RuntimeError("PYHOGLAKE_VARIANT_CODEC=native, but pyhoglake-variant-codec does not import (x)")
        table.prepare_append_tables.side_effect = refusal
        with pytest.raises(hoglake.HoglakeSinkError) as info:
            s.write(_variant_batch(), kafka_offsets=(("events", 0, 1, 3),))
        assert info.value.__cause__ is refusal
        assert hoglake.is_retryable(info.value) is False
        assert "PYHOGLAKE_VARIANT_CODEC=auto" in str(info.value)
        assert hoglake.is_retryable(refusal) is True, "the bare RuntimeError alone still reads as transient"
        assert _orphans(mock_metrics) == []
        catalog.commit_prepared.assert_not_called()

    def test_other_runtime_errors_keep_their_verdict(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        table.prepare_append_tables.side_effect = RuntimeError("something else entirely")
        with pytest.raises(RuntimeError) as info:
            s.write(_variant_batch())
        assert type(info.value) is RuntimeError
        assert not hoglake._is_native_codec_refusal(hoglake.HoglakeSinkError("PYHOGLAKE_VARIANT_CODEC=native, but x"))


class TestVariantFlushDeadline:
    """The per-attempt reservation follows the measured prepare."""

    def test_the_reservation_is_the_floor_until_a_prepare_has_run(self):
        from millpond.config import _PREPARE_ALLOWANCE_S

        s, *_ = _sink(columns=_VARIANT_COLUMNS)
        assert s._last_prepare_s is None
        assert s.write_flush_deadline()[1] == 30.0 + _PREPARE_ALLOWANCE_S

    def test_the_reservation_follows_a_measured_prepare(self):
        from millpond.config import _PREPARE_ALLOWANCE_S, _PREPARE_SAFETY

        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        # A clock that moves 40 s on every reading: a prepare spans at
        # least one reading, so the measured duration is >= 40 s and
        # the reservation is timeout + measured x safety, above the floor.
        t = {"now": 0.0}

        def clock():
            t["now"] += 40.0
            return t["now"]

        s._monotonic = clock
        s.write(_variant_batch())
        assert s._last_prepare_s is not None and s._last_prepare_s >= 40.0
        budget, reserve = s.write_flush_deadline()
        assert reserve == 30.0 + s._last_prepare_s * _PREPARE_SAFETY
        assert reserve > 30.0 + _PREPARE_ALLOWANCE_S

    def test_a_prepare_that_raised_is_measured_too(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        table.prepare_append_tables.side_effect = OSError("S3 stalled")
        t = {"now": 0.0}

        def clock():
            t["now"] += 40.0
            return t["now"]

        s._monotonic = clock
        with pytest.raises(OSError):
            s.write(_variant_batch())
        assert s._last_prepare_s is not None and s._last_prepare_s >= 40.0


class TestVariantRaiseWedge:
    """`raise` through the retry loop: one attempt, tagged permanent, no
    commit of rows or offsets, the final flush skipped. The partition
    stays where it is until the record is gone from the topic — the
    design, and the reason `null` is the default."""

    @patch("millpond.main.metrics")
    @patch("millpond.main.time")
    def test_one_attempt_no_retry_tagged_permanent(self, _time, _metrics):
        from millpond.main import _final_flush_decision, _is_permanent_write_failure, _write_with_retry

        s, client, catalog, ns, table = _sink(_cfg(hoglake_variant_on_invalid="raise"), columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        batch = _variant_batch(properties=['{"ok": 1}', "not json", "{}"])
        with pytest.raises(VariantEncodingError) as info:
            kwargs = {"kafka_offsets": (("events", 0, 1, 3),), "trigger": "size"}
            _write_with_retry(s, batch, destination="hoglake", write_kwargs=kwargs)
        assert table.prepare_append_tables.call_count == 1, "retried a refusal that cannot change"
        assert _is_permanent_write_failure(info.value)
        assert _final_flush_decision(3, info.value, started=True) == "skip"
        catalog.commit_prepared.assert_not_called()
        assert s._prepared is None

    @patch("millpond.main.metrics")
    @patch("millpond.main.time")
    def test_the_offsets_are_not_committed(self, _time, _metrics):
        from millpond.main import _flush

        s, client, catalog, ns, table = _sink(_cfg(hoglake_variant_on_invalid="raise"), columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        kafka = MagicMock()
        cfg = MagicMock(destination="hoglake", sort_by=None)
        batch = _variant_batch(properties=['{"ok": 1}', "not json", "{}"])
        with pytest.raises(VariantEncodingError):
            _flush(s, cfg, kafka, batch, batch.nbytes, 3, {("events", 0): (1, 3)}, 0.0, "size")
        kafka.commit.assert_not_called()


class _RecordingHttp:
    """Stands in for pyhoglake's private httpx client: records every
    timeout the sink sets on it."""

    def __init__(self) -> None:
        self.set: list = []

    @property
    def timeout(self):
        return self.set[-1] if self.set else None

    @timeout.setter
    def timeout(self, value) -> None:
        self.set.append(value)


class TestJsonTextColumnsHook:
    """`json_text_columns()` knows the live variant columns BEFORE the
    first conversion, through a read-only resolve into the write path's
    TTL'd cache; keeps a last-known answer across `reset_caches()`; and
    fails only when it has never read anything."""

    VARIANT = frozenset({"properties", "person_properties"})

    def test_known_before_the_first_write_by_a_read_only_resolve(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        assert s.json_text_columns() == self.VARIANT
        # One namespace GET, one table GET, one info read; nothing created,
        # declared or claimed.
        assert ns.table.call_count == 1
        assert table.info.call_count == 1
        ns.create_table.assert_not_called()
        table.alter.assert_not_called()
        assert s._table is None
        # Cached: a second ask reads nothing. The first write does NOT
        # reuse the peek's shape: the resolve reads once more, through the
        # write handle it just resolved, so the layout the flush is
        # computed under is the one pyhoglake encodes under (see
        # `TestVariantDeclarationChange` for the DDL that lands between).
        assert s.json_text_columns() == self.VARIANT
        assert table.info.call_count == 1
        assert s.write(_variant_batch()) == 3
        assert table.info.call_count == 2
        table.alter.assert_not_called()

    def test_the_peek_resolves_once_under_the_write_timeout_and_refreshes_cheaply(self):
        # The resolve (`Namespace.table()`, the server's totals scan) runs
        # once, under the write timeout; the handle is kept and every
        # later peek is one `info(totals=False)` under the short timeout.
        from millpond.config import _LIVENESS_BUDGET_S

        client, catalog, ns, table = _mock_stack(_VARIANT_COLUMNS)
        with patch("millpond.hoglake.HoglakeClient", return_value=client) as mock_client:
            s = hoglake.HoglakeSink(_cfg(hoglake_request_timeout_s=45.0))
        assert mock_client.call_args_list[1].kwargs["timeout"] == 45.0
        assert s.json_text_columns() == self.VARIANT
        assert s._peek_table is table
        assert client._http.timeout == httpx.Timeout(hoglake._PEEK_TIMEOUT_S)
        namespaces, tables, infos = catalog.namespace.call_count, ns.table.call_count, table.info.call_count
        for _ in range(3):
            s._live_info_read_at -= s._live_info_ttl_s() + 1
            assert s.json_text_columns() == self.VARIANT
        assert (catalog.namespace.call_count, ns.table.call_count) == (namespaces, tables)
        assert table.info.call_count == infos + 3
        # Never-read worst case against a hung catalog: the resolve chain
        # (list_namespaces, table, info) at the resolve timeout, every
        # attempt, plus the sleeps — inside the budget share by
        # construction, whatever the write timeout.
        backoff = sum(hoglake._PEEK_BACKOFF_S * (i + 1) for i in range(hoglake._PEEK_ATTEMPTS - 1))
        worst = hoglake._PEEK_ATTEMPTS * hoglake._PEEK_RESOLVE_REQUESTS * hoglake._PEEK_RESOLVE_TIMEOUT_S + backoff
        assert worst <= _LIVENESS_BUDGET_S * hoglake._PEEK_BUDGET_SHARE
        assert hoglake._PEEK_RESOLVE_TIMEOUT_S > hoglake._PEEK_TIMEOUT_S

    def test_the_resolve_timeout_is_clamped_below_a_long_write_timeout(self):
        # config allows a write timeout of hundreds of seconds with
        # HOGLAKE_MAX_RETRY_COUNT=1; the peek must not inherit it.
        client, catalog, ns, table = _mock_stack(_VARIANT_COLUMNS)
        client._http = _RecordingHttp()
        with patch("millpond.hoglake.HoglakeClient", return_value=client) as mock_client:
            s = hoglake.HoglakeSink(_cfg(hoglake_request_timeout_s=460.0))
        clamped = hoglake._PEEK_RESOLVE_TIMEOUT_S
        assert clamped < 460.0
        assert mock_client.call_args_list[1].kwargs["timeout"] == clamped
        assert s.json_text_columns() == self.VARIANT
        assert client._http.set == [httpx.Timeout(clamped), httpx.Timeout(hoglake._PEEK_TIMEOUT_S)]
        # And a short write timeout is not raised to the clamp.
        client2, *_ = _mock_stack(_VARIANT_COLUMNS)
        client2._http = _RecordingHttp()
        with patch("millpond.hoglake.HoglakeClient", return_value=client2):
            s2 = hoglake.HoglakeSink(_cfg(hoglake_request_timeout_s=12.0))
        s2.json_text_columns()
        assert client2._http.set[0] == httpx.Timeout(12.0)

    def test_a_resolve_after_a_dropped_handle_runs_under_the_resolve_timeout(self):
        # The handle was held (client at 5 s); the table went missing
        # (handle dropped); the table comes back: the re-resolve, with its
        # totals scan, must run under the resolve timeout again, not the
        # 5 s the client was left at.
        client, catalog, ns, table = _mock_stack(_VARIANT_COLUMNS)
        client._http = _RecordingHttp()
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            s = hoglake.HoglakeSink(_cfg(hoglake_request_timeout_s=45.0))
        assert s.json_text_columns() == self.VARIANT
        resolve, short = httpx.Timeout(s._peek_resolve_timeout_s), httpx.Timeout(hoglake._PEEK_TIMEOUT_S)
        assert client._http.set == [resolve, short]
        s._live_info_read_at -= s._live_info_ttl_s() + 1
        table.info.side_effect = NotFoundError("dropped")
        assert s.json_text_columns() == frozenset()
        assert s._peek_table is None and client._http.timeout == short
        _wire_info(table, table.state)  # the table is back
        s._peek_missing_at = None  # (the write path would have adopted it)
        assert s.json_text_columns() == self.VARIANT
        assert client._http.set == [resolve, short, resolve, short]

    def test_a_client_without_http_warns_once_and_keeps_the_resolve_timeout(self, caplog):
        client, catalog, ns, table = _mock_stack(_VARIANT_COLUMNS)
        del client._http  # a pyhoglake that restructured its transport
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            s = hoglake.HoglakeSink(_cfg())
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            assert s.json_text_columns() == self.VARIANT
            s._live_info_read_at -= s._live_info_ttl_s() + 1
            assert s.json_text_columns() == self.VARIANT
        warnings = [r for r in caplog.records if "Could not set the shape peek's request timeout" in r.message]
        assert len(warnings) == 1

    def test_a_missing_table_is_an_empty_set_cached_until_the_first_write(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        ns.table.side_effect = NotFoundError("no table")
        for _ in range(5):
            assert s.json_text_columns() == frozenset()
        # Negative cache: one GET for five conversions, nothing created.
        assert ns.table.call_count == 1
        ns.create_table.assert_not_called()
        catalog.create_namespace.assert_not_called()
        # The first write creates the table (the mock's `ns.table` still
        # says NotFound, so the create path runs) and the adopted shape
        # ends the negative cache.
        ns.create_table.return_value = table
        assert s.write(_batch()) == 1
        ns.create_table.assert_called_once()
        # The mock's created table carries the fixture's variant columns
        # (a real create would not): the adopted shape is the answer, and
        # the hook read nothing more than the write's own resolve.
        assert s.json_text_columns() == self.VARIANT
        assert ns.table.call_count == 2
        # And the peek RESUMES: the adopted shape ended the negative cache,
        # so once the cache is stale the hook reads again (re-resolving
        # the handle it dropped when the table was missing).
        assert s._peek_missing_at is None
        ns.table.side_effect = None
        ns.table.return_value = table
        infos = table.info.call_count
        s._live_info_read_at -= s._live_info_ttl_s() + 1
        assert s.json_text_columns() == self.VARIANT
        assert ns.table.call_count == 3
        assert table.info.call_count == infos + 1

    def test_a_missing_namespace_is_an_empty_set(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        catalog.namespace.side_effect = NotFoundError("no namespace")
        assert s.json_text_columns() == frozenset()
        catalog.create_namespace.assert_not_called()

    def test_a_table_dropped_under_a_cached_shape_answers_empty_and_drops_the_shape(self):
        # S1: NotFound from the info read while the write path still holds
        # the handle. Not a retryable error to exit on: the table is gone,
        # the answer is "no variant columns", and the write path finds
        # out on its own NotFound.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        s._live_info_read_at -= s._live_info_ttl_s() + 1  # stale, so the hook reads
        table.info.side_effect = NotFoundError("dropped")
        assert s.json_text_columns() == frozenset()
        assert s._live_info is None and s._live_columns == {}
        assert s._table is not None  # the write path's handle is its own business
        # The peek's handle is dropped: the next read re-resolves.
        assert s._peek_table is None

    def test_a_string_only_table_is_an_empty_set(self):
        s, *_ = _sink()
        assert s.json_text_columns() == frozenset()

    def test_after_a_reset_and_a_replay_the_hook_re_reads_and_the_replay_still_replays(self):
        # The gap the review found: reset_caches() empties the shape, the
        # retry REPLAYS the prepared payload (no resolve), so without a
        # read of its own the hook would answer nothing for every poll
        # until the next rebuild.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        offsets = (("events", 0, 1, 3),)
        catalog.commit_prepared.side_effect = [httpx.ConnectError("lost"), MagicMock(snapshot_id=8, schema_version=1)]
        with pytest.raises(httpx.ConnectError):
            s.write(_variant_batch(), kafka_offsets=offsets)
        s.reset_caches()
        assert s._live_columns == {} and s._prepared is not None
        reads_before = table.info.call_count
        assert s.json_text_columns() == self.VARIANT
        assert table.info.call_count == reads_before + 1
        # The frozen payload is untouched: the retry replays it verbatim.
        assert s._prepared is not None
        assert s.write(_variant_batch(), kafka_offsets=offsets) == 3
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 2

    @patch("millpond.hoglake.metrics")
    @patch("millpond.hoglake.time.sleep")
    def test_after_a_reset_a_failed_peek_answers_from_the_last_known_shape(self, mock_sleep, mock_metrics):
        # reset_caches() dropped the shape; the catalog is down; the
        # replay-only commit never re-resolves. The last-known answer is
        # safe (declarations are immutable) and the write path's ladder
        # owns the outage: no raise, no retry here, one attempt.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        s._live_info_read_at -= s._live_info_ttl_s() + 1
        s.json_text_columns()  # a stale cache: the peek resolves and holds its handle
        s.reset_caches()
        assert s._live_columns == {}
        assert s._peek_table is not None  # survives the reset, like the known answer
        tables, infos = ns.table.call_count, table.info.call_count
        table.info.side_effect = httpx.ConnectError("down")
        assert s.json_text_columns() == self.VARIANT
        assert ns.table.call_count == tables  # no re-resolve
        assert table.info.call_count == infos + 1  # ONE refresh attempt
        mock_sleep.assert_not_called()
        mock_metrics.errors_total.labels.assert_any_call(type="hoglake_shape_peek")

    @patch("millpond.hoglake.metrics")
    @patch("millpond.hoglake.time.sleep")
    def test_a_stale_cache_that_cannot_refresh_answers_from_the_cache(self, mock_sleep, mock_metrics, caplog):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        s._live_info_read_at -= s._live_info_ttl_s() + 1
        s.json_text_columns()  # a stale cache: the peek resolves and holds its handle
        t = {"now": s._monotonic()}
        s._monotonic = lambda: t["now"]
        t["now"] += s._live_info_ttl_s() + 1
        infos = table.info.call_count
        table.info.side_effect = httpx.ConnectError("down")
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            for _ in range(3):
                assert s.json_text_columns() == self.VARIANT
        mock_sleep.assert_not_called()
        # Backoff window: ONE read attempt for three conversions, one
        # count, one warning.
        assert table.info.call_count == infos + 1
        labels = mock_metrics.errors_total.labels.call_args_list
        assert sum(1 for c in labels if c.kwargs == {"type": "hoglake_shape_peek"}) == 1
        assert sum(1 for r in caplog.records if "Could not refresh the shape" in r.message) == 1
        # Past the window: one more attempt.
        t["now"] += hoglake._PEEK_RETRY_AFTER_S + 1
        assert s.json_text_columns() == self.VARIANT
        assert table.info.call_count == infos + 2
        # The write path adopting a shape ends the window (and the
        # staleness) at once.
        _wire_info(table, table.state)
        s._adopt_info(table.state)
        assert s._peek_failed_at is None
        assert s.json_text_columns() == self.VARIANT
        assert table.info.call_count == infos + 2  # fresh again: no read

    def test_a_stale_cache_is_re_read(self):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        s.write(_variant_batch())
        reads = table.info.call_count
        assert s.json_text_columns() == self.VARIANT
        assert table.info.call_count == reads  # fresh: no read
        s._live_info_read_at -= s._live_info_ttl_s() + 1
        assert s.json_text_columns() == self.VARIANT
        assert table.info.call_count == reads + 1

    @patch("millpond.hoglake.time.sleep")
    def test_never_read_a_transient_failure_is_retried_then_raised_permanent(self, mock_sleep):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        ns.table.side_effect = [httpx.ConnectError("blip"), table]
        assert s.json_text_columns() == self.VARIANT
        assert mock_sleep.call_count == 1
        # A fresh sink that has never read: down for good, three bounded
        # attempts, then a PERMANENT error (nothing retries it; nothing
        # is buffered at a first conversion, so no final flush ladder).
        s2, client2, catalog2, ns2, table2 = _sink(columns=_VARIANT_COLUMNS)
        mock_sleep.reset_mock()
        ns2.table.side_effect = httpx.ConnectError("down")
        with pytest.raises(hoglake.HoglakeSinkError) as info:
            s2.json_text_columns()
        assert isinstance(info.value.__cause__, httpx.ConnectError)
        assert hoglake.is_retryable(info.value) is False
        assert ns2.table.call_count == hoglake._PEEK_ATTEMPTS
        assert mock_sleep.call_count == hoglake._PEEK_ATTEMPTS - 1

    @patch("millpond.hoglake.time.sleep")
    def test_never_read_a_permanent_failure_is_raised_at_once(self, mock_sleep):
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        ns.table.side_effect = ValidationError("bad", status_code=422, detail="refused")
        with pytest.raises(hoglake.HoglakeSinkError) as info:
            s.json_text_columns()
        assert isinstance(info.value.__cause__, ValidationError)
        mock_sleep.assert_not_called()

    def test_the_resolve_time_refusals_fire_here_too(self):
        columns = [*_VARIANT_COLUMNS[:3], _col("properties", "variant", 4, 4, nullable=False), _VARIANT_COLUMNS[-1]]
        s, *_ = _sink(columns=columns)
        with pytest.raises(hoglake.HoglakeSinkError, match="NOT NULL"):
            s.json_text_columns()


class TestFailedPrepareBooksItsEncode:
    @patch("millpond.hoglake.metrics")
    def test_an_upload_failure_after_the_encode_books_the_encode_not_the_rows(self, mock_metrics):
        # Every group encoded, then the upload failed: the attempt spent
        # the encode, so its cost is observed; nothing published, so no
        # row counts.
        s, client, catalog, ns, table = _sink(columns=_VARIANT_COLUMNS)
        _wire_real_encode(table)
        encoded = table.prepare_append_tables.side_effect

        def upload_fails(groups, **kwargs):
            encoded(groups, **kwargs)
            raise OSError("S3 down")

        table.prepare_append_tables.side_effect = upload_fails
        with pytest.raises(OSError):
            s.write(_variant_batch(), kafka_offsets=(("events", 0, 1, 3),))
        (seconds,) = mock_metrics.variant_encode_seconds.labels.return_value.observe.call_args.args
        assert seconds > 0
        assert mock_metrics.variant_encode_seconds.labels.return_value.observe.call_count == 1
        mock_metrics.variant_rows_total.labels.assert_not_called()
        mock_metrics.variant_values_total.labels.assert_not_called()


# ---------------------------------------------------------------------------
# Object-prefix tables (Part 2 of the whales brief)
# ---------------------------------------------------------------------------


def _prefixed_sink(cfg=None, columns=_EVENTS_COLUMNS, spec=None, field="team_id"):
    """A sink resolved against a table whose `object_prefix_field` is
    `field` (`set_object_prefix_field` on the server), under `spec` —
    `identity(team_id), month(_inserted_at)` by default, the whales
    layout. The config matches the live spec unless `cfg` says
    otherwise."""
    spec = spec if spec is not None else _spec(("team_id", "identity"), ("_inserted_at", "month"))
    cfg = cfg or _cfg(hoglake_partition_by=(("team_id", "identity", None), ("_inserted_at", "month", None)))
    s, client, catalog, ns, table = _sink(cfg, columns=columns, partition_spec=spec)
    # `_wire_info` answers the live state object itself, so the field
    # set here is what every `table.info()` reports from now on.
    table.state.object_prefix_field = field
    return s, client, catalog, ns, table


def _prefix_refusal(detail: str = "file is not under the object prefix team_id=1/") -> ObjectPrefixViolationError:
    """The server's 422 as pyhoglake raises it: `message` is the CODE,
    the sentence is in `detail`, `table` off the structured body."""
    return ObjectPrefixViolationError(
        "object_prefix_violation", status_code=422, detail=detail, table="analytics.events"
    )


class TestObjectPrefixUnplaceableGroups:
    """D3: a partition group whose object-prefix value names no
    `<field>=<value>/` prefix — null, negative, non-canonical, out of the
    type's range, exactly what `object_prefix.parse_value` rejects and
    pyhoglake refuses on — is skipped after the fanout and its rows
    counted. The rows are lost and the offsets commit over them, as for
    `unsafe_field_name`; no row is copied to decide it."""

    OFFSETS = (("events", 0, 10, 14),)
    REASON = "unplaceable_object_prefix_value"

    @patch("millpond.hoglake.metrics")
    def test_staged_row_exact_write_holds_before_upload_when_any_group_is_skipped(self, mock_metrics):
        s, client, catalog, ns, table = _prefixed_sink()
        s.require_row_exact_writes()
        batch = pa.table({"uuid": ["a", "b"], "team_id": [1, None]})

        with pytest.raises(hoglake.StagedRowsSkippedError) as held:
            s.write(batch, kafka_offsets=self.OFFSETS)

        assert held.value.hold_reason == "hoglake_staged_rows_skipped"
        assert "1 row(s)" in str(held.value)
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()
        mock_metrics.records_skipped_total.labels.assert_not_called()
        assert s._prepared is None and s._prepared_skipped is None

    @patch("millpond.hoglake.metrics")
    def test_require_all_rows_uses_staged_hold_for_unplaceable_groups(self, mock_metrics):
        s, client, catalog, ns, table = _prefixed_sink()
        s.require_row_exact_writes()
        batch = pa.table({"uuid": ["a", "b"], "team_id": [1, None]})

        with pytest.raises(hoglake.StagedRowsSkippedError) as held:
            s.write(batch, kafka_offsets=self.OFFSETS, require_all_rows=True)

        assert held.value.hold_reason == "hoglake_staged_rows_skipped"
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_only_placeable_groups_reach_prepare_and_the_rest_are_counted(self, mock_metrics, caplog):
        s, client, catalog, ns, table = _prefixed_sink()
        # 2**63 does not fit the `long` column (pyarrow refuses the cast),
        # so the in-range extreme stands in for it; `-1` and null are the
        # two unplaceable shapes an int64 batch can carry.
        batch = pa.table({"uuid": ["a", "b", "c", "d", "e"], "team_id": [1, -1, None, 2**63 - 1, 0]})
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            assert s.write(batch, kafka_offsets=self.OFFSETS) == 3
        # Exactly the placeable groups, in batch order, with their wire values.
        assert [v[0] for v, _ in _groups()] == ["1", str(2**63 - 1), "0"]
        assert sorted(sum((g.column("uuid").to_pylist() for _, g in _groups()), [])) == ["a", "d", "e"]
        # Counted once, under one reason, for both unplaceable rows; the
        # commit landed, so the payload is gone and the rows published.
        mock_metrics.records_skipped_total.labels.assert_called_once_with(reason=self.REASON)
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(2)
        catalog.commit_prepared.assert_called_once()
        assert s._prepared is None and s._prepared_skipped is None
        # The commit message describes what was published, not what arrived.
        message = catalog.commit_prepared.call_args.args[0]["message"]
        assert message.startswith("records=3 files=3 partitions=3 ")
        line = next(r for r in caplog.records if "names no object prefix" in r.getMessage())
        assert "Skipped 2 record(s) in 2 partition group(s)" in line.getMessage()
        assert "'team_id'" in line.getMessage()
        assert "null, '-1'" in line.getMessage()
        assert self.REASON in line.getMessage()

    @patch("millpond.hoglake.metrics")
    def test_an_all_unplaceable_batch_publishes_nothing_and_is_not_an_error(self, mock_metrics):
        s, client, catalog, ns, table = _prefixed_sink()
        batch = pa.table({"uuid": ["a", "b", "c"], "team_id": pa.array([None, -5, None], pa.int64())})
        assert s.write(batch, kafka_offsets=self.OFFSETS) == 0
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()
        # Booked right away: there is no commit to book it at.
        mock_metrics.records_skipped_total.labels.assert_called_once_with(reason=self.REASON)
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(3)
        assert s._prepared is None and s._prepared_skipped is None
        # The sink is not wedged: the next flush publishes.
        assert s.write(pa.table({"uuid": ["x"], "team_id": [1]}), kafka_offsets=(("events", 0, 15, 15),)) == 1

    @patch("millpond.hoglake.metrics")
    def test_a_batch_that_lacks_the_column_is_skipped_whole(self, mock_metrics, caplog):
        # Alignment null-fills a live column the batch lacks, so an
        # upstream that stopped sending the field skips every row — at
        # warning, per flush, rather than wedging on pyhoglake's refusal.
        s, client, catalog, ns, table = _prefixed_sink()
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            assert s.write(pa.table({"uuid": ["a", "b"]}), kafka_offsets=self.OFFSETS) == 0
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(2)
        assert any("Skipped 2 record(s) in 1 partition group(s)" in r.getMessage() for r in caplog.records)
        table.prepare_append_tables.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_the_offsets_commit_over_the_skipped_rows(self, mock_metrics):
        # Through main.py's flush: the skip is a counted loss, never a
        # ValidationError the retry loop would have to classify.
        from millpond.main import _flush

        s, client, catalog, ns, table = _prefixed_sink()
        kafka = MagicMock()
        cfg = MagicMock(destination="hoglake", sort_by=None)
        batch = pa.table({"uuid": ["a", "b", "c"], "team_id": [1, -1, None]})
        with patch("millpond.main.metrics"), patch("millpond.main.time"):
            _flush(s, cfg, kafka, batch, batch.nbytes, 3, {("events", 0): (10, 12)}, 0.0, "size")
        kafka.commit.assert_called_once()
        catalog.commit_prepared.assert_called_once()

    @patch("millpond.hoglake.metrics")
    def test_without_the_option_every_value_is_a_partition(self, mock_metrics):
        # The same spec, no object prefix: Iceberg gives a null (and a
        # negative) source value its own partition and pyhoglake writes
        # the file. Nothing is skipped and nothing is counted.
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None), ("_inserted_at", "month", None)))
        s, client, catalog, ns, table = _sink(
            cfg, partition_spec=_spec(("team_id", "identity"), ("_inserted_at", "month"))
        )
        batch = pa.table({"uuid": ["a", "b", "c"], "team_id": [1, None, -1]})
        assert s.write(batch, kafka_offsets=self.OFFSETS) == 3
        assert [v[0] for v, _ in _groups()] == ["1", None, "-1"]
        mock_metrics.records_skipped_total.labels.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_nothing_unplaceable_means_no_log_no_metric(self, mock_metrics, caplog):
        s, client, catalog, ns, table = _prefixed_sink()
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            assert s.write(pa.table({"uuid": ["a", "b"], "team_id": [1, 2]}), kafka_offsets=self.OFFSETS) == 2
        mock_metrics.records_skipped_total.labels.assert_not_called()
        assert not any("names no object prefix" in r.getMessage() for r in caplog.records)

    @patch("millpond.hoglake.metrics")
    def test_the_skip_runs_before_the_variant_encode(self, mock_metrics):
        # On the whales shape (variant columns + prefix) a skipped group's
        # JSON is never encoded: pyhoglake receives only placeable groups,
        # retyped to json as before.
        spec = PartitionSpec(spec_id=1, fields=(PartitionField(3, "identity", None),))
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _prefixed_sink(cfg, columns=[*_VARIANT_COLUMNS], spec=spec)
        assert s.write(_variant_batch(team_id=[1, None, 2]), kafka_offsets=self.OFFSETS) == 2
        published = pa.concat_tables([g for _, g in _groups()])
        assert published.column("uuid").to_pylist() == ["a", "c"]
        assert published.schema.field("properties").type == pa.json_()
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(1)

    @patch("millpond.hoglake.metrics")
    def test_a_rebuilt_flush_books_its_skipped_rows_once(self, mock_metrics):
        # The first attempt is refused as a re-prepare and rebuilt; the
        # rebuild skips the same group again. Booked at publication, once.
        s, client, catalog, ns, table = _prefixed_sink()
        catalog.commit_prepared.side_effect = [
            DdlSinceReadSnapshotError(
                "ddl_since_read_snapshot",
                status_code=409,
                detail="concurrent DDL since snapshot 41 on table(s): analytics.events",
                tables=("analytics.events",),
                read_snapshot=41,
            ),
            MagicMock(snapshot_id=8, schema_version=1),
        ]
        batch = pa.table({"uuid": ["a", "b", "c"], "team_id": [1, None, 2]})
        with pytest.raises(hoglake.HoglakeSinkError):
            s.write(batch, kafka_offsets=self.OFFSETS)
        mock_metrics.records_skipped_total.labels.assert_not_called()  # nothing published yet
        s.reset_caches()
        assert s.write(batch, kafka_offsets=self.OFFSETS) == 2
        mock_metrics.records_skipped_total.labels.assert_called_once_with(reason=self.REASON)
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(1)

    @patch("millpond.hoglake.metrics")
    def test_a_receipt_books_the_skipped_rows_once_too(self, mock_metrics):
        # The rows are in the lake from an earlier process; this one
        # published nothing but the flush IS resolved, so its skip is
        # booked here and nowhere else.
        s, client, catalog, ns, table = _prefixed_sink()
        catalog.commit_prepared.side_effect = ValidationError(
            "validation", status_code=422, detail="idempotency_key reused with a different request"
        )
        batch = pa.table({"uuid": ["a", "b"], "team_id": [1, None]})
        assert s.write(batch, kafka_offsets=self.OFFSETS) == 0
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(1)
        assert s._prepared_skipped is None

    def test_the_predicate_is_pyhoglakes(self):
        # Hand-built groups through the module function: every shape
        # `object_prefix.parse_value` rejects, and nothing it accepts.
        from pyhoglake import object_prefix

        info = _FakeInfo(
            columns=tuple(_EVENTS_COLUMNS),
            partition_spec=_spec(("team_id", "identity"), ("_inserted_at", "month")),
            object_prefix_field="team_id",
        )
        part = pa.table({"uuid": ["x"]})
        values = ("0", "7", "042", "+4", "-1", None, "", "4.0", str(2**63 - 1), str(2**63))
        groups = [((v, "680"), part) for v in values]
        kept, skipped = hoglake._skip_unplaceable_groups(groups, info)
        assert [v[0] for v, _ in kept] == ["0", "7", str(2**63 - 1)]
        assert skipped == {"042": 1, "+4": 1, "-1": 1, None: 1, "": 1, "4.0": 1, str(2**63): 1}
        for v, _ in kept:
            assert object_prefix.parse_value(v[0], "long") is not None
        for v in skipped:
            assert object_prefix.parse_value(v, "long") is None

    def test_without_the_option_the_module_function_is_a_pass_through(self):
        info = _FakeInfo(columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "identity")))
        groups = [(("-1",), pa.table({"uuid": ["x"]})), ((None,), pa.table({"uuid": ["y"]}))]
        assert hoglake._skip_unplaceable_groups(groups, info) == (groups, {})

    def test_the_warning_names_a_bounded_list_of_values(self, caplog):
        s, client, catalog, ns, table = _prefixed_sink()
        s._live_info = _FakeInfo(columns=tuple(_EVENTS_COLUMNS), object_prefix_field="team_id")
        s._prepared_skipped = {str(-i): 1 for i in range(1, 15)} | {None: 3}
        with patch("millpond.hoglake.metrics") as mock_metrics, caplog.at_level(logging.WARNING):
            s._book_skipped()
        line = next(r.getMessage() for r in caplog.records if "names no object prefix" in r.getMessage())
        assert "Skipped 17 record(s) in 15 partition group(s)" in line
        assert line.count("'-") == 9 and "null" in line  # null first, then 9 of the 14 values
        assert "and 5 more value(s)" in line
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(17)
        assert s._prepared_skipped is None


class TestObjectPrefixNotNullColumn:
    """A NOT NULL object-prefix column. pyarrow refuses to cast nulls to a
    non-nullable field, so without `_grouping_schema` one null `team_id`
    (or a batch lacking the column, null-filled) failed the whole flush
    before the skip ran and the partition stuck with every valid row.
    Now the batch is grouped under a schema where only that field is
    nullable, the unplaceable groups are skipped, and the retained groups
    are cast to the strict catalog schema pyhoglake must see."""

    OFFSETS = (("events", 0, 10, 14),)
    REASON = "unplaceable_object_prefix_value"
    COLUMNS = [_col("team_id", "long", 3, 3, nullable=False) if c.name == "team_id" else c for c in _EVENTS_COLUMNS]

    def _sink(self, cfg=None):
        return _prefixed_sink(cfg, columns=self.COLUMNS)

    @patch("millpond.hoglake.metrics")
    def test_mixed_nulls_publish_the_valid_groups_under_the_strict_schema(self, mock_metrics):
        s, client, catalog, ns, table = self._sink()
        batch = pa.table({"uuid": ["a", "b", "c", "d"], "team_id": [1, None, 2, None]})
        assert s.write(batch, kafka_offsets=self.OFFSETS) == 2
        assert [v[0] for v, _ in _groups()] == ["1", "2"]
        for _, group in _groups():
            field = group.schema.field("team_id")
            # The exact catalog schema reaches pyhoglake: NOT NULL, field id.
            assert field.nullable is False
            assert field.metadata[b"PARQUET:field_id"] == b"3"
            assert group.column("team_id").null_count == 0
        mock_metrics.records_skipped_total.labels.assert_called_once_with(reason=self.REASON)
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(2)
        catalog.commit_prepared.assert_called_once()
        assert s._prepared is None

    def test_the_strict_cast_of_a_retained_group_shares_its_buffers(self):
        # Only nullability changes between the grouping schema and the
        # strict one, so the second cast relabels: same data buffer.
        from pyhoglake.types import columns_to_arrow_schema

        info = _FakeInfo(
            columns=tuple(self.COLUMNS), partition_spec=_spec(("team_id", "identity")), object_prefix_field="team_id"
        )
        strict = columns_to_arrow_schema(tuple(self.COLUMNS), variant="json")
        loose = hoglake._grouping_schema(strict, info)
        group = pa.table({c.name: [None] if c.name != "team_id" else [5] for c in self.COLUMNS}).cast(loose)
        retained = group.cast(strict)
        assert retained.schema.field("team_id").nullable is False
        assert retained.schema.field("team_id").metadata[b"PARQUET:field_id"] == b"3"
        before = group.column("team_id").chunk(0).buffers()[1].address
        after = retained.column("team_id").chunk(0).buffers()[1].address
        assert before == after

    @patch("millpond.hoglake.metrics")
    def test_all_null_publishes_nothing_and_commits_the_offsets(self, mock_metrics):
        from millpond.main import _flush

        s, client, catalog, ns, table = self._sink()
        kafka = MagicMock()
        cfg = MagicMock(destination="hoglake", sort_by=None)
        batch = pa.table({"uuid": ["a", "b", "c"], "team_id": pa.array([None, None, None], pa.int64())})
        with patch("millpond.main.metrics"), patch("millpond.main.time"):
            _flush(s, cfg, kafka, batch, batch.nbytes, 3, {("events", 0): (10, 12)}, 0.0, "size")
        kafka.commit.assert_called_once()
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(3)

    @patch("millpond.hoglake.metrics")
    def test_a_batch_without_the_column_is_skipped_whole_not_failed(self, mock_metrics, caplog):
        # `_null_fill_missing` fills the NOT NULL column with nulls; those
        # must be skippable, not a cast failure.
        s, client, catalog, ns, table = self._sink()
        with caplog.at_level(logging.WARNING, logger="millpond.hoglake"):
            assert s.write(pa.table({"uuid": ["a", "b"]}), kafka_offsets=self.OFFSETS) == 0
        mock_metrics.records_skipped_total.labels.return_value.inc.assert_called_once_with(2)
        assert any("Skipped 2 record(s) in 1 partition group(s)" in r.getMessage() for r in caplog.records)
        table.prepare_append_tables.assert_not_called()
        # Not wedged: the next batch, with the column, publishes.
        assert s.write(pa.table({"uuid": ["x"], "team_id": [1]}), kafka_offsets=(("events", 0, 15, 15),)) == 1

    def test_the_variant_not_null_refusal_does_not_misfire(self):
        # A NOT NULL prefix column is not a NOT NULL VARIANT column: the
        # table resolves, and only a NOT NULL variant is refused.
        spec = PartitionSpec(spec_id=1, fields=(PartitionField(3, "identity", None),))
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        columns = [
            _col("team_id", "long", 3, 3, nullable=False) if c.name == "team_id" else c for c in _VARIANT_COLUMNS
        ]
        s, client, catalog, ns, table = _prefixed_sink(cfg, columns=columns, spec=spec)
        assert s.write(_variant_batch(team_id=[1, None, 2]), kafka_offsets=self.OFFSETS) == 2
        not_null_variant = [*columns[:3], _col("properties", "variant", 4, 4, nullable=False), *columns[4:]]
        s2, *_ = _prefixed_sink(cfg, columns=not_null_variant, spec=spec)
        with pytest.raises(hoglake.HoglakeSinkError, match=r"variant column\(s\) \['properties'\]"):
            s2.write(_variant_batch(), kafka_offsets=self.OFFSETS)

    def test_a_nullable_prefix_column_takes_the_single_cast(self):
        # `_grouping_schema` is the identity there, so nothing changed for
        # the nullable (production) shape.
        from pyhoglake.types import columns_to_arrow_schema

        info = _FakeInfo(
            columns=tuple(_EVENTS_COLUMNS), partition_spec=_spec(("team_id", "identity")), object_prefix_field="team_id"
        )
        target = columns_to_arrow_schema(tuple(_EVENTS_COLUMNS), variant="json")
        assert hoglake._grouping_schema(target, info) is target
        info_not_null = _FakeInfo(
            columns=tuple(self.COLUMNS), partition_spec=_spec(("team_id", "identity")), object_prefix_field="team_id"
        )
        strict = columns_to_arrow_schema(tuple(self.COLUMNS), variant="json")
        loose = hoglake._grouping_schema(strict, info_not_null)
        assert loose is not strict
        assert loose.field("team_id").nullable is True
        assert loose.field("team_id").metadata == strict.field("team_id").metadata
        assert [f.with_nullable(True) for f in loose] == [f.with_nullable(True) for f in strict]
        # Without the option: identity, NOT NULL or not.
        plain = _FakeInfo(columns=tuple(self.COLUMNS), partition_spec=_spec(("team_id", "identity")))
        assert hoglake._grouping_schema(strict, plain) is strict


class TestObjectPrefixResolve:
    """What the sink refuses at resolve on an object-prefix table, with
    the reason, rather than letting pyhoglake or the server refuse the
    first flush after the table is claimed."""

    def test_a_config_without_the_identity_field_is_refused_before_any_alter(self):
        # Item 4 of the brief: millpond never issues a spec alter that
        # drops the identity field the prefix is named by. A config that
        # would is refused at adopt, naming the field and the live spec,
        # and no alter is built.
        cfg = _cfg(hoglake_partition_by=(("_inserted_at", "month", None),))
        s, client, catalog, ns, table = _prefixed_sink(cfg)
        with pytest.raises(hoglake.HoglakeSinkError, match=r"does not carry identity\(team_id\)") as caught:
            s.write(_rows(2), kafka_offsets=(("events", 0, 1, 2),))
        # `_check_object_prefix`'s own sentence, not `_reconcile_specs`'
        # generic spec mismatch (which would also fire, later, with a
        # message that names neither the prefix nor why the field is
        # load-bearing).
        message = str(caught.value)
        assert "names its object prefix by identity(team_id)" in message
        assert "millpond will not ask for one" in message
        assert "HOGLAKE_PARTITION_BY month(_inserted_at)" in message
        assert "identity(team_id), month(_inserted_at)" in message
        assert "Hoglake never re-specs a table behind your back" not in message
        assert hoglake.is_retryable(caught.value) is False
        table.alter.assert_not_called()
        table.prepare_append_tables.assert_not_called()

    def test_an_unset_partition_config_is_refused_the_same_way(self):
        s, client, catalog, ns, table = _prefixed_sink(_cfg(hoglake_partition_by=None))
        with pytest.raises(hoglake.HoglakeSinkError, match="is unset"):
            s.write(_rows(2), kafka_offsets=(("events", 0, 1, 2),))
        table.alter.assert_not_called()

    def test_a_matching_config_reconciles_with_no_alter(self):
        s, client, catalog, ns, table = _prefixed_sink()
        assert s.write(_rows(3), kafka_offsets=(("events", 0, 1, 3),)) == 3
        table.alter.assert_not_called()
        assert s._reconciled_specs == hoglake._spec_identity(table.state)

    def test_a_prefix_field_with_no_identity_spec_field_is_refused(self):
        # A layout the server never installs; refused here with the table
        # named rather than by pyhoglake at prepare with a group named.
        cfg = _cfg(hoglake_partition_by=(("team_id", "bucket", 16),))
        s, client, catalog, ns, table = _prefixed_sink(cfg, spec=_spec(("team_id", "bucket", 16)))
        with pytest.raises(hoglake.HoglakeSinkError, match="no single identity field"):
            s.write(_rows(2), kafka_offsets=(("events", 0, 1, 2),))
        table.prepare_append_tables.assert_not_called()

    def test_a_prefix_field_of_a_non_integer_type_is_refused(self):
        s, client, catalog, ns, table = _prefixed_sink(field="uuid")
        with pytest.raises(hoglake.HoglakeSinkError, match="'string' column, not one of"):
            s.write(_rows(2), kafka_offsets=(("events", 0, 1, 2),))

    def test_a_prefix_field_that_is_not_a_column_is_refused(self):
        s, client, catalog, ns, table = _prefixed_sink(field="tenant")
        with pytest.raises(hoglake.HoglakeSinkError, match="not a live column"):
            s.write(_rows(2), kafka_offsets=(("events", 0, 1, 2),))

    def test_the_option_adopted_on_a_ttl_re_read_is_checked_too(self):
        # The check runs on every adopt, like the variant checks: a
        # layout that appears under a running pod is judged at the next
        # re-read, not on the first flush after. (A layout the server
        # would never install, so the refusal is reachable at all.)
        s, client, catalog, ns, table = _sink(
            _cfg(hoglake_partition_by=(("team_id", "identity", None),)),
            partition_spec=_spec(("team_id", "identity")),
        )
        assert s.write(_rows(2), kafka_offsets=(("events", 0, 1, 2),)) == 2
        table.state.object_prefix_field = "uuid"
        s._live_info_read_at = -1e9  # past the TTL
        with pytest.raises(hoglake.HoglakeSinkError, match="object-prefix field 'uuid'.*'string' column"):
            s.write(_rows(2), kafka_offsets=(("events", 0, 3, 4),))

    def test_the_peek_refuses_exactly_as_the_write_path_does(self):
        # `json_text_columns()` adopts the shape read-only before the first
        # conversion, through the same `_adopt_info`, so a layout this
        # config cannot write is refused from the consume loop with the
        # very message the write would raise — permanent either way, like
        # the NOT NULL variant check.
        cfg = _cfg(hoglake_partition_by=(("_inserted_at", "month", None),))
        s, client, catalog, ns, table = _prefixed_sink(cfg)
        with pytest.raises(hoglake.HoglakeSinkError, match=r"does not carry identity\(team_id\)") as peeked:
            s.json_text_columns()
        assert hoglake.is_retryable(peeked.value) is False
        assert s._table is None  # nothing claimed
        s2, client2, catalog2, ns2, table2 = _prefixed_sink(cfg)
        with pytest.raises(hoglake.HoglakeSinkError) as written:
            s2.write(_rows(2), kafka_offsets=(("events", 0, 1, 2),))
        assert str(peeked.value) == str(written.value)
        table.alter.assert_not_called()
        table.prepare_append_tables.assert_not_called()
        table2.prepare_append_tables.assert_not_called()


class TestObjectPrefixCommitRefusal:
    """422 `object_prefix_violation` at commit: the payload is abandoned
    (its uploads are orphans), the cached shape dropped, and the flush
    rebuilt against a fresh read ONCE — the server's `retry: re-prepare`.
    A second refusal of the same flush is permanent."""

    OFFSETS = (("events", 0, 30, 41),)

    @patch("millpond.hoglake.metrics")
    def test_the_first_refusal_abandons_the_payload_and_is_retryable(self, mock_metrics):
        s, client, catalog, ns, table = _prefixed_sink()
        refused = _prefix_refusal()
        catalog.commit_prepared.side_effect = refused
        with pytest.raises(hoglake.HoglakeSinkError, match="rebuilds once") as caught:
            s.write(pa.table({"uuid": ["a", "b"], "team_id": [1, 2]}), kafka_offsets=self.OFFSETS)
        assert caught.value.__cause__ is refused
        assert caught.value.retryable is True
        assert hoglake.is_retryable(caught.value) is True
        assert s._prepared is None
        # The cached shape is dropped by `_commit_prepared` itself, before
        # it branches on the refusal — so a direct caller that retries
        # WITHOUT `reset_caches()` still rebuilds against a fresh read.
        assert s._live_info is None
        assert s._reconciled_specs is None
        # Two files (two teams), both orphaned under the refusal's own
        # reason label, which is what tells it from a re-spec on a
        # dashboard.
        assert _orphans(mock_metrics) == [("object_prefix_violation", 2)]
        mock_metrics.hoglake_files_written_total.inc.assert_not_called()
        table.info.reset_mock()
        catalog.commit_prepared.side_effect = MagicMock(snapshot_id=8, schema_version=1)
        assert s.write(pa.table({"uuid": ["a", "b"], "team_id": [1, 2]}), kafka_offsets=self.OFFSETS) == 2
        assert table.info.call_count == 1  # rebuilt against a fresh read, no reset_caches() needed

    @patch("millpond.hoglake.metrics")
    def test_the_retry_rebuilds_against_a_fresh_read_and_commits(self, mock_metrics):
        s, client, catalog, ns, table = _prefixed_sink()
        catalog.commit_prepared.side_effect = [_prefix_refusal(), MagicMock(snapshot_id=8, schema_version=1)]
        with pytest.raises(hoglake.HoglakeSinkError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        table.info.reset_mock()
        s.reset_caches()  # main.py's loop, between attempts
        assert s.write(_rows(2), kafka_offsets=self.OFFSETS) == 2
        assert table.prepare_append_tables.call_count == 2  # rebuilt, not replayed
        assert table.info.call_count == 1  # read fresh
        assert ns.table.call_count == 2  # re-resolved
        # A landed commit clears the one-rebuild marker.
        assert s._object_prefix_rebuilt_for is None

    @patch("millpond.hoglake.metrics")
    def test_the_second_refusal_of_the_same_flush_is_permanent(self, mock_metrics):
        s, client, catalog, ns, table = _prefixed_sink()
        catalog.commit_prepared.side_effect = [_prefix_refusal(), _prefix_refusal("still under the root")]
        with pytest.raises(hoglake.HoglakeSinkError) as first:
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert first.value.retryable is True
        s.reset_caches()
        with pytest.raises(hoglake.HoglakeSinkError, match="twice") as second:
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert second.value.retryable is False
        assert hoglake.is_retryable(second.value) is False
        assert "still under the root" in str(second.value)
        assert "Not retried" in str(second.value)
        # Both payloads were abandoned, and both fanouts (two teams, two
        # files each) counted.
        assert _orphans(mock_metrics) == [("object_prefix_violation", 2), ("object_prefix_violation", 2)]
        assert s._prepared is None
        assert table.prepare_append_tables.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_the_marker_survives_reset_caches_but_not_a_landed_commit(self, mock_metrics):
        s, client, catalog, ns, table = _prefixed_sink()
        later = (("events", 0, 42, 50),)
        catalog.commit_prepared.side_effect = [
            _prefix_refusal(),  # flush A, first time: retryable
            MagicMock(snapshot_id=8, schema_version=1),  # flush A lands
            _prefix_refusal(),  # flush B, first time: retryable again
            MagicMock(snapshot_id=9, schema_version=1),
        ]
        with pytest.raises(hoglake.HoglakeSinkError) as a1:
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert a1.value.retryable is True
        s.reset_caches()
        assert s._object_prefix_rebuilt_for == self.OFFSETS  # survived the reset
        assert s.write(_rows(2), kafka_offsets=self.OFFSETS) == 2
        with pytest.raises(hoglake.HoglakeSinkError) as b1:
            s.write(_rows(2), kafka_offsets=later)
        assert b1.value.retryable is True, "flush B inherited flush A's verdict"
        s.reset_caches()
        assert s.write(_rows(2), kafka_offsets=later) == 2

    @patch("millpond.hoglake.metrics")
    def test_a_different_flush_refused_first_time_is_retryable(self, mock_metrics):
        # Flush A is refused and never lands (a direct caller moves on);
        # flush B's first refusal is still its own first.
        s, client, catalog, ns, table = _prefixed_sink()
        catalog.commit_prepared.side_effect = [_prefix_refusal(), _prefix_refusal()]
        with pytest.raises(hoglake.HoglakeSinkError) as a1:
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert a1.value.retryable is True
        with pytest.raises(hoglake.HoglakeSinkError) as b1:
            s.write(_rows(2), kafka_offsets=(("events", 0, 42, 50),))
        assert b1.value.retryable is True

    @patch("millpond.hoglake.metrics")
    def test_an_anonymous_flush_is_identified_by_its_idempotency_key(self, mock_metrics):
        # No offsets: `_flush_key` mints a fresh key per call, so every
        # anonymous write is a new flush with its own one rebuild — and
        # the marker never reads `()` or None, which two unrelated
        # anonymous flushes would share.
        s, client, catalog, ns, table = _prefixed_sink()
        catalog.commit_prepared.side_effect = [_prefix_refusal(), _prefix_refusal()]
        with pytest.raises(hoglake.HoglakeSinkError) as first:
            s.write(_rows(2))
        assert first.value.retryable is True
        marker = s._object_prefix_rebuilt_for
        assert marker[0] == "idempotency_key"
        uuid.UUID(marker[1])
        with pytest.raises(hoglake.HoglakeSinkError) as second:
            s.write(_rows(2))
        assert second.value.retryable is True
        assert s._object_prefix_rebuilt_for != marker

    def test_a_raw_object_prefix_violation_is_permanent(self):
        # The pre-upload shape: pyhoglake's own placement check refused
        # the batch (a null or non-canonical value the sink did not
        # drop). It is a ValidationError, and a retry replays it.
        assert hoglake.is_retryable(_prefix_refusal()) is False
        assert hoglake.is_retryable(ValidationError("a group of analytics.events has a null 'team_id'")) is False

    def test_the_generic_422_arm_still_discards_other_validation_refusals(self):
        # The new arm is narrower than the one below it: a plain 422 keeps
        # its "discard and raise permanent" behaviour.
        s, client, catalog, ns, table = _prefixed_sink()
        catalog.commit_prepared.side_effect = ValidationError("validation", status_code=422, detail="bad spec_id")
        with pytest.raises(ValidationError):
            s.write(_rows(2), kafka_offsets=self.OFFSETS)
        assert s._prepared is None
        assert s._object_prefix_rebuilt_for is None


class TestObjectPrefixPrepareInputs:
    """What reaches `prepare_append_tables` on an object-prefix table is
    what reached it before: the placement, the footer proof and the D4
    stats registration are pyhoglake's, driven by the TableInfo its own
    read returns, and the sink passes no new keyword for them."""

    def test_no_footer_stats_keyword_is_passed(self):
        # The threshold is pyhoglake's default (1 MiB, the server's
        # hydrator floor); a keyword would be a TypeError on a pyhoglake
        # that does not place, which `_check_object_prefix` refuses with
        # a better message first.
        s, client, catalog, ns, table = _prefixed_sink()
        s.write(pa.table({"uuid": ["a"], "team_id": [7]}), kafka_offsets=(("events", 0, 1, 1),))
        kwargs = _prepare_kwargs(table)
        assert "footer_stats_min_bytes" not in kwargs
        assert kwargs["deferred_stats"] is True
        assert kwargs["expected_table_uuid"] == TABLE_UUID

    def test_the_groups_carry_the_identity_value_as_the_wire_string(self):
        # pyhoglake reads the prefix value off the partition tuple the
        # sink hands it (at `key_index`, as the transform's string form).
        s, client, catalog, ns, table = _prefixed_sink()
        s.write(pa.table({"uuid": ["a", "b", "c"], "team_id": [7, 7, 532]}), kafka_offsets=(("events", 0, 1, 3),))
        assert [values[0] for values, _ in _groups()] == ["7", "532"]
        assert [g.num_rows for _, g in _groups()] == [2, 1]


# ---------------------------------------------------------------------------
# Catalog authentication (HOGLAKE_AUTH_*): what reaches HoglakeClient(auth=)
# ---------------------------------------------------------------------------


class TestCatalogAuth:
    """millpond authenticates to the catalog through pyhoglake's `auth=`:
    one credential object shared by the write-path client and the peek
    client, chosen from the config the way hoglake's docs/auth.md
    describes clients — client credentials, a fixed token, or a token
    file that follows a rotated Secret."""

    def test_no_credential_builds_the_clients_without_auth(self):
        cfg = _cfg()
        with patch("millpond.hoglake.HoglakeClient") as mock_client:
            hoglake.HoglakeSink(cfg)
        assert mock_client.call_args.kwargs["auth"] is None

    def test_client_credentials_reach_both_clients_as_one_object(self):
        # One ClientCredentials, not one per client: it caches the token,
        # so sharing it is one mint per lifetime, not one per client.
        cfg = _cfg(
            hoglake_auth_token_url="http://issuer.local/oauth/token",
            hoglake_auth_client_id="hlc_abc",
            hoglake_auth_client_secret="s3cret",
            hoglake_auth_audience="hoglake",
        )
        with patch("millpond.hoglake.HoglakeClient") as mock_client:
            sink = hoglake.HoglakeSink(cfg)
            sink._peek_client  # noqa: B018 — force the second client if it is lazy
        auths = {id(call.kwargs["auth"]) for call in mock_client.call_args_list}
        auth = mock_client.call_args_list[0].kwargs["auth"]
        assert isinstance(auth, hoglake.ClientCredentialsAuth)
        assert auth._token_url == "http://issuer.local/oauth/token"
        assert auth._credentials == ("hlc_abc", "s3cret")
        assert auth._audience == "hoglake"
        assert len(auths) == 1

    def test_audience_defaults_to_hoglake(self):
        cfg = _cfg(
            hoglake_auth_token_url="http://issuer.local/oauth/token",
            hoglake_auth_client_id="hlc_abc",
            hoglake_auth_client_secret="s3cret",
            hoglake_auth_audience=None,
        )
        assert hoglake.make_catalog_auth(cfg)._audience == "hoglake"

    def test_fixed_token_is_a_bearer_token(self):
        cfg = _cfg(hoglake_auth_token="eyJ.fixed.token")
        auth = hoglake.make_catalog_auth(cfg)
        assert isinstance(auth, BearerToken)
        request = httpx.Request("GET", "http://localhost:28080/v1/catalogs/millpond")
        flow = auth.auth_flow(request)
        sent = next(flow)
        assert sent.headers["Authorization"] == "Bearer eyJ.fixed.token"

    def test_token_file_is_read_and_sent(self, tmp_path):
        path = tmp_path / "token"
        path.write_text("first-token\n")
        auth = hoglake.make_catalog_auth(_cfg(hoglake_auth_token_file=str(path)))
        assert isinstance(auth, hoglake.TokenFile)
        request = httpx.Request("GET", "http://localhost:28080/v1/catalogs/millpond")
        flow = auth.auth_flow(request)
        sent = next(flow)
        assert sent.headers["Authorization"] == "Bearer first-token"
        with pytest.raises(StopIteration):
            flow.send(httpx.Response(200, request=sent))

    def test_token_file_is_reread_when_it_changes(self, tmp_path):
        # The kubelet rewrites a mounted Secret on rotation; the next
        # request must carry the new token without a restart.
        path = tmp_path / "token"
        path.write_text("first-token")
        auth = hoglake.TokenFile(str(path))
        assert auth._read() == "first-token"
        path.write_text("second-token")
        import os

        os.utime(path, ns=(path.stat().st_atime_ns, path.stat().st_mtime_ns + 1_000_000))
        assert auth._read() == "second-token"

    def test_token_file_401_rereads_once_and_retries_only_if_it_changed(self, tmp_path):
        path = tmp_path / "token"
        path.write_text("stale")
        auth = hoglake.TokenFile(str(path))
        request = httpx.Request("GET", "http://localhost:28080/v1/catalogs/millpond")
        # Unchanged file: the 401 is the answer, no retry.
        flow = auth.auth_flow(request)
        sent = next(flow)
        with pytest.raises(StopIteration):
            flow.send(httpx.Response(401, request=sent))
        # Rotated file whose mtime did NOT move (a writer that preserves
        # timestamps, or a rotation inside the clock's granularity): the
        # mtime check cannot see it, the 401 can — one re-read, one retry.
        stat = path.stat()
        path.write_text("fresh")
        import os

        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        flow = auth.auth_flow(request)
        sent = next(flow)
        assert sent.headers["Authorization"] == "Bearer stale"
        retried = flow.send(httpx.Response(401, request=sent))
        assert retried.headers["Authorization"] == "Bearer fresh"
        with pytest.raises(StopIteration):
            flow.send(httpx.Response(200, request=retried))

    def test_token_file_vanishing_mid_rotation_keeps_the_held_token(self, tmp_path):
        path = tmp_path / "token"
        path.write_text("held")
        auth = hoglake.TokenFile(str(path))
        assert auth._read() == "held"
        path.unlink()
        assert auth._read() == "held"

    def test_token_file_missing_at_first_read_is_a_sink_error(self, tmp_path):
        auth = hoglake.TokenFile(str(tmp_path / "absent"))
        with pytest.raises(hoglake.HoglakeSinkError, match="cannot be read"):
            auth._read()

    def test_token_file_empty_at_first_read_is_a_sink_error(self, tmp_path):
        path = tmp_path / "token"
        path.write_text("   \n")
        with pytest.raises(hoglake.HoglakeSinkError, match="is empty"):
            hoglake.TokenFile(str(path))._read()


# ---------------------------------------------------------------------------
# Append-only table tokens (hoglake docs/auth.md, "Append-only table tokens")
# ---------------------------------------------------------------------------

_APPEND_TABLE_UUID = "5f0c3a52-7d4e-4c1e-9a43-2b1f0c9d8e77"


class _TabCallerHoglake:
    """A hoglake server, emulated at the HTTP layer, as an append-only
    table token (`cat: {"millpond": ["append"]}`, `tab: {"millpond":
    [<uuid>]}`) sees it under `enforce`.

    The route allowlist is hoglake's `AuthPolicy.TAB_ROUTES`: the catalog
    reads, the table GET and its reads, and `POST …/commit` /
    `…/commit/prepared`. Every other route answers 403 `forbidden`
    worded as `insufficientScope` words it, before any handler runs. A
    commit is checked as the contract's step 1 and 3 check it: no
    `deletes`, an `expected_table_uuid` on every append naming the
    granted table, and every path under `<data_path>/data/<ns>/<table>/`.

    `allow_all=True` is a server in `warn`/`off` with no token sent: every
    route answers, nothing is checked but what a commit needs."""

    DATA_PATH = "s3://bucket/lake/"

    def __init__(self, *, columns, allow_all: bool = False, token: str | None = "append-token") -> None:
        self.columns = [dict(c) for c in columns]
        self.allow_all = allow_all
        self.token = token
        self.requests: list[httpx.Request] = []
        self.refused: list[tuple[str, str]] = []
        self.commits: list[dict] = []
        self.files: list[dict] = []
        self.receipts: dict[str, tuple[dict, dict]] = {}
        self.snapshot = 41
        # The incarnation the table GETs answer with (a recreate changes it).
        self.table_uuid = _APPEND_TABLE_UUID
        # When set, the ALTER route answers this status (a transient 5xx)
        # before any authorization check, as a gateway in front would.
        self.alter_status: int | None = None

    # -- operator side ---------------------------------------------------

    def operator_adds_column(self, name: str, type_: str) -> None:
        """What an operator's ALTER does, with a credential that may."""
        self.columns.append(
            {"name": name, "type": type_, "field_id": 100 + len(self.columns), "ordinal": len(self.columns) + 1}
        )
        self.snapshot += 1

    def operator_promotes_column(self, name: str, to: str) -> None:
        for column in self.columns:
            if column["name"] == name:
                column["type"] = to
        self.snapshot += 1

    # -- the wire ---------------------------------------------------------

    def _table(self) -> dict:
        return {
            "name": "events",
            "namespace": "analytics",
            "table_uuid": self.table_uuid,
            "columns": self.columns,
            "record_count": None,
            "file_count": None,
            "file_size_bytes": None,
            "snapshot_id": self.snapshot,
            "read_snapshot_id": self.snapshot,
        }

    def _forbidden(self, request: httpx.Request, route: str) -> httpx.Response:
        self.refused.append((request.method, route))
        return httpx.Response(
            403,
            json={
                "error": "forbidden",
                "detail": f"this credential does not hold 'write' on 'millpond' (route {route})",
            },
        )

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.token is not None and request.headers.get("authorization") != f"Bearer {self.token}":
            return httpx.Response(401, json={"error": "missing_token", "detail": "a bearer token is required"})
        path = request.url.path
        base = "/v1/catalogs/millpond"
        table = f"{base}/namespaces/analytics/tables/events"
        method = request.method
        if method == "GET" and path == base:
            return httpx.Response(
                200,
                json={
                    "name": "millpond",
                    "data_path": self.DATA_PATH,
                    "head_snapshot_id": self.snapshot,
                    "schema_version": 1,
                },
            )
        if method == "GET" and path == table:
            return httpx.Response(200, json=self._table())
        if method == "GET" and path == f"{table}/files":
            return httpx.Response(200, json=self.files)
        if method == "GET" and path.startswith(f"{base}/namespaces/") and "/tables/" in path:
            # Any other table, as hoglake words it for a `tab` caller: a
            # resolved table outside the grant is a missing table.
            return httpx.Response(404, json={"error": "not_found", "detail": "table not found"})
        if method == "POST" and path == f"{base}/commit/prepared":
            return self._commit(request)
        if method == "POST" and path == f"{table}/alter" and self.alter_status is not None:
            return httpx.Response(self.alter_status, json={"error": "unavailable", "detail": "try again"})
        if not self.allow_all:
            # The emulated allowlist's own route names, for the refusal.
            route = path.replace(base, "/v1/catalogs/{catalog}")
            return self._forbidden(request, route)
        if method == "GET" and path == f"{base}/namespaces":
            return httpx.Response(200, json=["analytics"])
        if method == "GET" and path == f"{base}/options":
            return httpx.Response(200, json={"snapshot_retention_seconds": 3600})
        if method == "POST" and path == f"{table}/alter":
            import json as _json

            for op in _json.loads(request.content)["ops"]:
                if op["op"] == "add_column":
                    self.operator_adds_column(op["column"]["name"], op["column"]["type"])
                elif op["op"] == "promote_column":
                    self.operator_promotes_column(op["name"], op["to"])
            body = self._table()
            return httpx.Response(200, json=body)
        return httpx.Response(404, json={"error": "not_found", "detail": path})

    def _commit(self, request: httpx.Request) -> httpx.Response:
        import json as _json

        body = _json.loads(request.content)
        self.commits.append(body)
        if not self.allow_all:
            # Step 1, the body: no deletes; every append names a granted table.
            if body.get("deletes"):
                return self._forbidden(request, "/v1/catalogs/{catalog}/commit/prepared (deletes)")
            prefix = f"{self.DATA_PATH}data/analytics/events/"
            for entry in body["appends"]:
                if entry.get("expected_table_uuid") != _APPEND_TABLE_UUID:
                    return httpx.Response(404, json={"error": "not_found", "detail": "table not found"})
                for f in entry["files"]:
                    # Step 3's positive path ownership.
                    if not f["path"].startswith(prefix):
                        return httpx.Response(422, json={"error": "validation", "detail": f"path {f['path']}"})
        key = body.get("idempotency_key")
        if isinstance(key, str) and key in self.receipts:
            previous, response = self.receipts[key]
            if previous != body:
                return httpx.Response(
                    422,
                    json={
                        "error": "validation",
                        "detail": "idempotency_key reused with a different request",
                    },
                )
            return httpx.Response(200, json=response)
        self.snapshot += 1
        response = {"snapshot_id": self.snapshot, "schema_version": 1}
        if isinstance(key, str):
            self.receipts[key] = (body, response)
        for entry in body.get("appends", []):
            self.files.extend(dict(f) for f in entry.get("files", []))
        return httpx.Response(200, json=response)


_TAB_COLUMNS = [
    {"name": "uuid", "type": "string", "field_id": 1, "ordinal": 1},
    {"name": "event", "type": "string", "field_id": 2, "ordinal": 2},
    {"name": "team_id", "type": "long", "field_id": 3, "ordinal": 3},
    {"name": "_inserted_at", "type": "timestamptz", "field_id": 4, "ordinal": 4},
]


@pytest.fixture
def tab_server(monkeypatch):
    """A sink built on REAL pyhoglake clients whose transport is a
    `_TabCallerHoglake`, with object storage stubbed at pyhoglake's upload
    seam (the uploads are recorded, their bytes kept for reading back)."""
    import pyhoglake.client as pyhoglake_client
    from pyhoglake import HoglakeClient as RealHoglakeClient

    # The real handle, not the autouse fixture's mock redirect: this is the
    # code path an append-only token takes.
    monkeypatch.setattr(hoglake, "_namespace_handle", lambda catalog, name: pyhoglake_client.Namespace(catalog, name))
    uploads: list = []
    monkeypatch.setattr(pyhoglake_client, "perform_upload", lambda fs, put, upload: uploads.append(upload))
    monkeypatch.setattr(hoglake.HoglakeSink, "_probe_object_store", lambda self, catalog: None)

    def build(server: _TabCallerHoglake, cfg):
        def client(base_url, *, s3=None, timeout=30.0, auth=None):
            real = RealHoglakeClient(base_url, s3=s3, timeout=timeout, auth=auth)
            real._http.close()
            real._http = httpx.Client(
                base_url=real.base_url + "/v1",
                timeout=timeout,
                auth=auth,
                transport=httpx.MockTransport(lambda request: server.handle(request)),
            )
            return real

        with patch("millpond.hoglake.HoglakeClient", side_effect=client):
            return hoglake.HoglakeSink(cfg)

    build.uploads = uploads
    return build


def _tab_batch() -> pa.Table:
    return pa.table({"uuid": ["u1", "u2"], "event": ["$pageview", "$pageview"], "team_id": [1, 2]})


_OFFSETS = (("events_json", 0, 10, 11),)


class TestAppendOnlyTableToken:
    """millpond under an append-only table token: it reaches only the
    routes the token may use, sends what the commit check requires, and
    holds a batch whose new column it may not add instead of publishing
    it without the column (the stream-writer credential checklist's
    "schema-drift test with an append-only token, and the plan that keeps
    new columns' values")."""

    def test_a_flush_uses_only_the_routes_a_tab_caller_may(self, tab_server):
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        # The first conversion's peek, then a flush: neither may need a
        # listing. `Catalog.namespace()` lists namespaces, which is 403.
        assert sink.json_text_columns() == frozenset()
        assert sink.write(_tab_batch(), kafka_offsets=_OFFSETS) == 2
        assert ("GET", "/v1/catalogs/{catalog}/namespaces") not in server.refused
        assert len(server.commits) == 1
        # The one route still refused is pyhoglake's retention read, which
        # it answers with an assumed retention (a contract gap: options is
        # not in the `tab` allowlist).
        assert {route for _method, route in server.refused} <= {"/v1/catalogs/{catalog}/options"}

    def test_staged_replay_after_restart_requires_receipt_read_permission(self, tab_server):
        columns = [
            *_TAB_COLUMNS,
            {"name": "inserted_at", "type": "timestamptz", "field_id": 5, "ordinal": 5},
            {"name": "_source_inserted_at_version", "type": "int16", "field_id": 6, "ordinal": 6},
        ]
        server = _TabCallerHoglake(columns=columns)
        conversion = staged.convert([b'{"uuid":"u1","event":"$pageview","team_id":1,"source_id":"s1","copy_id":"c1"}'])
        assert conversion.table is not None
        clock = datetime(2026, 3, 1, tzinfo=UTC)

        def lookup(keys):
            return [
                staged.Receipt(int(key.team_id), key.target_generation, key.source_id, key.copy_id, clock, 1)
                for key in keys
            ]

        def build():
            inner = tab_server(
                server,
                _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"),
            )
            return staged.StagedSink(inner, receipt_lookup=lookup)

        first = build()
        original = server.handle
        lost = {"once": True}

        def lose_first_answer(request):
            response = original(request)
            if request.url.path.endswith("/commit/prepared") and lost.pop("once", False):
                raise httpx.ReadTimeout("answer lost", request=request)
            return response

        server.handle = lose_first_answer
        with pytest.raises(httpx.ReadTimeout):
            first.write(conversion.table, kafka_offsets=_OFFSETS)
        server.handle = original
        assert len(server.files) == 1

        fresh = build()
        with pytest.raises(staged.StagingEvidenceHeld, match="commit-receipt"):
            fresh.write(conversion.table, kafka_offsets=_OFFSETS)
        assert len(server.files) == 1
        assert not any(request.url.path.endswith("/files") for request in server.requests)

    def test_staged_first_publication_under_append_only_does_not_list_files(self, tab_server):
        columns = [
            *_TAB_COLUMNS,
            {"name": "inserted_at", "type": "timestamptz", "field_id": 5, "ordinal": 5},
            {"name": "_source_inserted_at_version", "type": "int16", "field_id": 6, "ordinal": 6},
        ]
        server = _TabCallerHoglake(columns=columns)
        conversion = staged.convert([b'{"uuid":"u1","event":"$pageview","team_id":1,"source_id":"s1","copy_id":"c1"}'])
        assert conversion.table is not None
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        inner = tab_server(
            server,
            _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"),
        )
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [
                staged.Receipt(int(key.team_id), key.target_generation, key.source_id, key.copy_id, clock, 1)
                for key in keys
            ],
        )
        assert sink.write(conversion.table, kafka_offsets=_OFFSETS) == 1
        assert len(server.commits) == 1
        assert not any(request.url.path.endswith("/files") for request in server.requests)

    def test_the_commit_carries_what_the_append_check_requires(self, tab_server):
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        sink.write(_tab_batch(), kafka_offsets=_OFFSETS)
        (body,) = server.commits
        assert not body.get("deletes")
        assert [entry["expected_table_uuid"] for entry in body["appends"]] == [_APPEND_TABLE_UUID]
        assert body["author"] == "millpond/events/0"
        paths = [f["path"] for entry in body["appends"] for f in entry["files"]]
        assert paths and all(p.startswith("s3://bucket/lake/data/analytics/events/") for p in paths)
        assert paths == [u.uri for u in tab_server.uploads]
        assert all(r.headers["authorization"] == "Bearer append-token" for r in server.requests)

    def test_a_replayed_commit_registers_the_same_paths_and_no_new_ones(self, tab_server):
        # A lost answer is resent byte-identically (the receipt replays it);
        # a retry never mints a second set of paths for the same flush.
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        original = server.handle
        lost = {"once": True}

        def lose_first_answer(request):
            response = original(request)
            if request.url.path.endswith("/commit/prepared") and lost.pop("once", False):
                raise httpx.ReadTimeout("answer lost", request=request)
            return response

        server.handle = lose_first_answer
        with pytest.raises(httpx.ReadTimeout):
            sink.write(_tab_batch(), kafka_offsets=_OFFSETS)
        sink.reset_caches()
        sink.write(_tab_batch(), kafka_offsets=_OFFSETS)
        first, second = server.commits
        assert first == second
        assert len(tab_server.uploads) == len(first["appends"][0]["files"])

    def test_a_new_column_holds_the_flush_instead_of_dropping_it(self, tab_server, caplog):
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("plan", pa.array(["scale", "free"]))
        with (
            caplog.at_level(logging.ERROR, logger="millpond.hoglake"),
            pytest.raises(hoglake.SchemaChangeRefusedError) as held,
        ):
            sink.write(batch, kafka_offsets=_OFFSETS)
        # A hold, not a retry and not a crash: main.py keeps the batch.
        assert isinstance(held.value, hoglake.FlushHeld)
        assert held.value.columns == ("plan",)
        assert "millpond.analytics.events" in str(held.value) and "add column plan (string)" in str(held.value)
        assert held.value.errors_total_type == "hoglake_schema_change_refused"
        assert not hoglake.is_retryable(held.value)
        assert "Apply the change with a write/operator credential" in caplog.text
        # Nothing was published, and nothing was uploaded to be orphaned.
        assert server.commits == []
        assert tab_server.uploads == []
        assert ("POST", "/v1/catalogs/{catalog}/namespaces/analytics/tables/events/alter") in server.refused

    def test_once_an_operator_adds_the_column_the_held_batch_lands_whole(self, tab_server):
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("plan", pa.array(["scale", "free"]))
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            sink.write(batch, kafka_offsets=_OFFSETS)
        # Still missing: held again, as often as it is attempted.
        sink.reset_caches()
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            sink.write(batch, kafka_offsets=_OFFSETS)
        server.operator_adds_column("plan", "string")
        sink.reset_caches()  # what main.py does before every held attempt
        alters_before = sum(1 for _m, r in server.refused if r.endswith("/alter"))
        assert sink.write(batch, kafka_offsets=_OFFSETS) == 2
        assert sum(1 for _m, r in server.refused if r.endswith("/alter")) == alters_before
        (upload,) = tab_server.uploads
        written = pq.read_table(pa.BufferReader(upload.body))
        assert written.column("plan").to_pylist() == ["scale", "free"]

    def test_a_transient_alter_failure_on_a_held_retry_holds_again(self, tab_server):
        # 403 holds the batch; the retry's ALTER meets a 503 instead (a
        # gateway blip), with the commit route as writable as ever. The old
        # per-column fallback dropped the column there, published the rest
        # and released the hold. Nothing may be published until `plan` is
        # live, so the retry holds again.
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("plan", pa.array(["scale", "free"]))
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            sink.write(batch, kafka_offsets=_OFFSETS)
        server.alter_status = 503
        sink.refresh_for_held_retry()
        with pytest.raises(hoglake.SchemaChangeRefusedError, match=r"still not live: plan \(missing\)") as held:
            sink.write(batch, kafka_offsets=_OFFSETS)
        assert isinstance(held.value, hoglake.FlushHeld)
        assert held.value.columns == ("plan",)
        assert server.commits == []
        assert tab_server.uploads == []
        # A plain reset (the write loop's, after some other failure) keeps
        # the precondition too: it is not a cache.
        sink.reset_caches()
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            sink.write(batch, kafka_offsets=_OFFSETS)
        assert server.commits == []

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_403_then_503_through_the_main_loop_commits_no_offsets_and_stays_held(
        self, _main_metrics, _main_server, tab_server
    ):
        from millpond.main import _flush, _FlushHold

        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("plan", pa.array(["scale", "free"]))
        cfg = MagicMock()
        cfg.sort_by = None
        cfg.destination = "hoglake"
        kafka = MagicMock()
        kafka.assignment.return_value = []
        offsets = {("events_json", 0): (10, 11)}
        hold = _FlushHold()
        with pytest.raises(hoglake.SchemaChangeRefusedError) as first:
            _flush(sink, cfg, kafka, batch, 100, 2, offsets, 1.0)
        hold.enter(kafka, first.value, now=0.0)
        server.alter_status = 503
        sink.refresh_for_held_retry()
        with pytest.raises(hoglake.SchemaChangeRefusedError) as second:
            _flush(sink, cfg, kafka, batch, 100, 2, offsets, 31.0)
        hold.enter(kafka, second.value, now=31.0)
        kafka.commit.assert_not_called()
        assert hold.active
        assert server.commits == []

    def test_a_held_retry_whose_own_alter_succeeds_publishes_the_column(self, tab_server):
        # The other way a held change is met: this attempt applied it (the
        # credential was widened meanwhile).
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("plan", pa.array(["scale", "free"]))
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            sink.write(batch, kafka_offsets=_OFFSETS)
        server.allow_all = True
        sink.refresh_for_held_retry()
        assert sink.write(batch, kafka_offsets=_OFFSETS) == 2
        (upload,) = tab_server.uploads
        assert pq.read_table(pa.BufferReader(upload.body)).column("plan").to_pylist() == ["scale", "free"]
        # Released: the precondition is gone with the flush that met it.
        assert sink._held_schema == {}

    def test_a_held_promotion_is_not_released_by_a_transient_failure(self, tab_server):
        columns = [dict(c) for c in _TAB_COLUMNS] + [{"name": "score", "type": "float", "field_id": 5, "ordinal": 5}]
        server = _TabCallerHoglake(columns=columns)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("score", pa.array([0.1, 0.2], type=pa.float64()))
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            sink.write(batch, kafka_offsets=_OFFSETS)
        server.alter_status = 503
        sink.refresh_for_held_retry()
        with pytest.raises(hoglake.SchemaChangeRefusedError, match=r"score \(float, needs double\)"):
            sink.write(batch, kafka_offsets=_OFFSETS)
        assert server.commits == []
        server.operator_promotes_column("score", "double")
        sink.refresh_for_held_retry()
        assert sink.write(batch, kafka_offsets=_OFFSETS) == 2

    def test_a_held_retry_reads_the_table_without_a_totals_scan(self, tab_server):
        # The resolve (the table GET with totals) is paid once; each held
        # retry re-reads the kept handle with `totals=false` only.
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("plan", pa.array(["scale", "free"]))
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            sink.write(batch, kafka_offsets=_OFFSETS)
        table_path = "/v1/catalogs/millpond/namespaces/analytics/tables/events"

        def totals_reads(requests):
            return [
                r
                for r in requests
                if r.method == "GET" and r.url.path == table_path and r.url.params.get("totals") != "false"
            ]

        assert len(totals_reads(server.requests)) == 1  # the resolve
        seen = len(server.requests)
        for _ in range(3):
            sink.refresh_for_held_retry()
            with pytest.raises(hoglake.SchemaChangeRefusedError):
                sink.write(batch, kafka_offsets=_OFFSETS)
        retries = server.requests[seen:]
        assert totals_reads(retries) == []
        assert any(r.method == "GET" and r.url.path == table_path for r in retries)
        # And the operator's ALTER is still seen through the kept handle.
        server.operator_adds_column("plan", "string")
        sink.refresh_for_held_retry()
        assert sink.write(batch, kafka_offsets=_OFFSETS) == 2
        assert totals_reads(server.requests[seen:]) == []

    def test_a_held_retry_on_a_recreated_table_resolves_it_again(self, tab_server):
        # The kept handle reads by name; a different uuid is a new
        # incarnation, and the pod resolves it from scratch (and keys the
        # flush to it) rather than writing under the old one's identity.
        server = _TabCallerHoglake(columns=_TAB_COLUMNS, allow_all=True, token=None)
        sink = tab_server(server, _cfg())
        assert sink.write(_tab_batch(), kafka_offsets=_OFFSETS) == 2
        recreated = "0b6c1f8e-2d3a-4e5f-8a9b-1c2d3e4f5a6b"
        server.table_uuid = recreated
        sink.refresh_for_held_retry()
        assert sink.write(_tab_batch(), kafka_offsets=(("events_json", 0, 12, 13),)) == 2
        assert sink._table_uuid == recreated
        assert server.commits[-1]["appends"][0]["expected_table_uuid"] == recreated

    def test_a_refused_promotion_holds_too(self, tab_server):
        # A narrower live column would take the batch's values through a
        # narrowing cast; the hold keeps them until it is widened.
        columns = [dict(c) for c in _TAB_COLUMNS] + [{"name": "score", "type": "float", "field_id": 5, "ordinal": 5}]
        server = _TabCallerHoglake(columns=columns)
        sink = tab_server(server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token"))
        batch = _tab_batch().append_column("score", pa.array([0.1, 0.2], type=pa.float64()))
        with pytest.raises(hoglake.SchemaChangeRefusedError, match="promote column score from float to double"):
            sink.write(batch, kafka_offsets=_OFFSETS)
        assert server.commits == []

    def test_a_table_the_token_does_not_cover_is_a_clear_stop(self, tab_server):
        # A `tab` grant is a uuid: the same name after a recreate, or any
        # other table, answers 404, and creating it is refused.
        server = _TabCallerHoglake(columns=_TAB_COLUMNS)
        sink = tab_server(
            server, _cfg(hoglake_auth_token="append-token", hoglake_auth_source="token", hoglake_table="other")
        )
        with pytest.raises(hoglake.HoglakeSinkError, match="may not create it") as stop:
            sink.write(_tab_batch(), kafka_offsets=_OFFSETS)
        assert not hoglake.is_retryable(stop.value)
        assert server.commits == []

    def test_without_auth_no_authorization_header_is_sent_and_evolution_still_alters(self, tab_server):
        # Auth not configured: today's behaviour, unchanged. No header on
        # any request, and a server that lets the ALTER through gets one.
        server = _TabCallerHoglake(columns=_TAB_COLUMNS, allow_all=True, token=None)
        sink = tab_server(server, _cfg())
        batch = _tab_batch().append_column("plan", pa.array(["scale", "free"]))
        assert sink.write(batch, kafka_offsets=_OFFSETS) == 2
        assert all("authorization" not in r.headers for r in server.requests)
        assert any(r.url.path.endswith("/alter") for r in server.requests)
        assert server.refused == []


class TestSchemaChangeRefusedOnTheMockStack:
    """The same rule on the mocked stack the rest of this file uses: a 403
    on any evolution ALTER is a hold; other refusals keep their old
    meaning."""

    @staticmethod
    def _forbidden() -> HoglakeError:
        return HoglakeError(
            "forbidden",
            status_code=403,
            detail="this credential does not hold 'write' on 'millpond' (route /alter)",
        )

    def test_batched_add_403_holds_without_the_per_column_fallback(self):
        s, client, catalog, ns, table = _sink()
        table.alter.side_effect = self._forbidden()
        with pytest.raises(hoglake.SchemaChangeRefusedError) as held:
            s.write(_batch(plan=["a"], tier=["b"]))
        assert set(held.value.columns) == {"plan", "tier"}
        assert table.alter.call_count == 1  # no per-column retries of the same refusal
        table.prepare_append_tables.assert_not_called()

    def test_single_add_403_holds(self):
        s, client, catalog, ns, table = _sink()
        table.alter.side_effect = self._forbidden()
        with pytest.raises(hoglake.SchemaChangeRefusedError):
            s.write(_batch(uuid=["a"], plan=["x"]))
        table.prepare_append_tables.assert_not_called()

    def test_a_401_on_the_alter_fails_the_flush_rather_than_dropping(self):
        s, client, catalog, ns, table = _sink()
        table.alter.side_effect = HoglakeError("invalid_token", status_code=401)
        with pytest.raises(HoglakeError) as failed:
            s.write(_batch(uuid=["a"], plan=["x"]))
        assert failed.value.status_code == 401
        table.prepare_append_tables.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_other_refusals_still_degrade_as_before(self, mock_metrics):
        # A 422 is about the column itself (e.g. a name the server will not
        # take): the old per-column degradation is unchanged.
        s, client, catalog, ns, table = _sink()
        table.alter.side_effect = ValidationError("validation", status_code=422, detail="bad column")
        assert s.write(_batch(uuid=["a"], plan=["x"])) == 1
        assert "plan" not in _published().schema.names

    def test_a_403_declaring_the_layout_names_the_remedy(self):
        cfg = _cfg(hoglake_partition_by=(("team_id", "identity", None),))
        s, client, catalog, ns, table = _sink(cfg)
        table.alter.side_effect = self._forbidden()
        with pytest.raises(hoglake.HoglakeSinkError, match="may not declare it"):
            s.write(_batch())


class TestRequiredColumns:
    _TYPES = {"inserted_at": pa.timestamp("us", tz="UTC"), "_source_inserted_at_version": pa.int16()}

    @staticmethod
    def _evidence_batch() -> pa.Table:
        return pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([datetime(2026, 1, 1, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array([1], type=pa.int16()),
            }
        )

    def _evidence_sink(self):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        return s, client, catalog, ns, table

    def _clock_batches(self):
        first = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([None], type=pa.timestamp("us", tz="UTC")),
        )
        second = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([datetime(2026, 1, 2, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
        )
        return first, second

    @patch("millpond.hoglake.metrics")
    def test_required_column_add_failure_holds_instead_of_dropping(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        s.require_columns(self._TYPES)
        table.alter.side_effect = ValidationError("nope", status_code=422)

        with pytest.raises(hoglake.RequiredColumnsRefusedError) as held:
            s.write(self._evidence_batch())

        assert "inserted_at" in str(held.value)
        assert "would be dropped" in str(held.value)
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()
        assert s._held_schema == {}

    def test_required_column_missing_from_batch_refuses_before_prepare(self):
        s, client, catalog, ns, table = _sink()
        s.require_columns(self._TYPES)

        with pytest.raises(hoglake.HoglakeSinkError, match="required column"):
            s.write(_batch())

        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_replay_refuses_prepared_payload_when_receipt_evidence_changes(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        first = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([None], type=pa.timestamp("us", tz="UTC")),
        )
        second = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([datetime(2026, 1, 2, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
        )
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost"), MagicMock()]

        with pytest.raises(httpx.ReadTimeout):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        assert s._prepared is not None
        assert catalog.commit_prepared.call_count == 1
        s.reset_caches()

        with pytest.raises(hoglake.HoglakeSinkError) as held:
            s.write(second, kafka_offsets=offsets, commit_key="staged-key")

        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        with pytest.raises(hoglake.HoglakeSinkError) as held:
            s.write(second, kafka_offsets=offsets, commit_key="staged-key")
        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        assert s.write(first, kafka_offsets=offsets, commit_key="staged-key") == 1
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_confirmed_pre_send_failure_rebuilds_prepared_payload_for_corrected_evidence(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        first = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([None], type=pa.timestamp("us", tz="UTC")),
        )
        second = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([datetime(2026, 1, 2, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
        )
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [httpx.ConnectError("refused"), MagicMock()]

        with pytest.raises(httpx.ConnectError):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        s.reset_caches()

        assert s.write(second, kafka_offsets=offsets, commit_key="staged-key") == 1
        assert s._prepared is None
        assert table.prepare_append_tables.call_count == 2
        assert catalog.commit_prepared.call_count == 2
        assert [call.args[0]["idempotency_key"] for call in catalog.commit_prepared.call_args_list] == [
            "staged-key",
            "staged-key",
        ]

    @patch("millpond.hoglake.metrics")
    def test_uncertain_send_after_pre_send_failure_still_holds_changed_evidence(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        first = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([None], type=pa.timestamp("us", tz="UTC")),
        )
        second = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([datetime(2026, 1, 2, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
        )
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [httpx.ConnectError("refused"), httpx.ReadTimeout("lost")]

        with pytest.raises(httpx.ConnectError):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        s.reset_caches()
        with pytest.raises(httpx.ReadTimeout):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        s.reset_caches()

        with pytest.raises(hoglake.HoglakeSinkError) as held:
            s.write(second, kafka_offsets=offsets, commit_key="staged-key")
        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_commit_queue_timeout_rebuilds_prepared_payload_for_corrected_evidence(self, mock_metrics):
        s, client, catalog, ns, table = self._evidence_sink()
        first, second = self._clock_batches()
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [
            HoglakeError("commit_queue_timeout", status_code=503),
            MagicMock(),
        ]

        with pytest.raises(HoglakeError):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        s.reset_caches()

        assert s.write(second, kafka_offsets=offsets, commit_key="staged-key") == 1
        assert s._prepared is None
        assert table.prepare_append_tables.call_count == 2
        assert catalog.commit_prepared.call_count == 2
        assert [call.args[0]["idempotency_key"] for call in catalog.commit_prepared.call_args_list] == [
            "staged-key",
            "staged-key",
        ]

    @patch("millpond.hoglake.metrics")
    def test_commit_queue_timeout_after_uncertain_send_still_holds_changed_evidence(self, mock_metrics):
        s, client, catalog, ns, table = self._evidence_sink()
        first, second = self._clock_batches()
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [
            httpx.ReadTimeout("lost"),
            HoglakeError("commit_queue_timeout", status_code=503),
        ]

        with pytest.raises(httpx.ReadTimeout):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        s.reset_caches()
        with pytest.raises(HoglakeError):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        s.reset_caches()

        with pytest.raises(hoglake.HoglakeSinkError) as held:
            s.write(second, kafka_offsets=offsets, commit_key="staged-key")
        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_commit_outcome_unknown_holds_changed_evidence(self, mock_metrics):
        s, client, catalog, ns, table = self._evidence_sink()
        first, second = self._clock_batches()
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [HoglakeError("commit_outcome_unknown", status_code=503)]

        with pytest.raises(HoglakeError):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        s.reset_caches()

        with pytest.raises(hoglake.HoglakeSinkError) as held:
            s.write(second, kafka_offsets=offsets, commit_key="staged-key")
        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_lost_reused_key_response_acknowledges_matching_receipt_and_generation(self, mock_metrics):
        s, client, catalog, ns, table = self._evidence_sink()
        first, second = self._clock_batches()
        offsets = (("events", 0, 0, 0),)
        digest = hoglake._staged_evidence_digest(second)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost")]

        with pytest.raises(httpx.ReadTimeout):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        assert s._prepared is not None
        client._request.side_effect = None
        client._request.return_value = {"operation_id": "staged-key", "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [MagicMock(snapshot_id=7, message=f"staged_evidence={digest}")]

        assert s.write(second, kafka_offsets=offsets, commit_key="staged-key") == 0
        assert s._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert _orphans(mock_metrics) == [("already_published", 1)]
        mock_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="already_published")

    @pytest.mark.parametrize(
        "receipt",
        [
            {"snapshot_id": 7, "schema_version": 1},
            {"operation_id": "other", "snapshot_id": 7, "schema_version": 1},
            {"operation_id": "staged-key", "snapshot_id": True, "schema_version": 1},
        ],
    )
    @patch("millpond.hoglake.metrics")
    def test_reused_key_malformed_receipt_holds_without_reading_snapshot(self, mock_metrics, receipt):
        s, client, catalog, ns, table = self._evidence_sink()
        batch = self._evidence_batch()
        offsets = (("events", 0, 0, 0),)
        key = "staged-key"
        digest = hoglake._staged_evidence_digest(batch)
        catalog.commit_prepared.side_effect = [
            ValidationError(
                "validation",
                status_code=422,
                detail="idempotency_key reused with a different request",
            )
        ]
        client._request.side_effect = None
        client._request.return_value = receipt
        catalog.snapshots.return_value = [MagicMock(snapshot_id=7, message=f"staged_evidence={digest}")]

        with pytest.raises(hoglake.HoglakeSinkError, match="malformed commit receipt") as held:
            s.write(batch, kafka_offsets=offsets, commit_key=key)

        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert catalog.snapshots.call_count == 0
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_lost_response_missing_receipt_keeps_holding_without_second_post(self, mock_metrics):
        s, client, catalog, ns, table = self._evidence_sink()
        first, second = self._clock_batches()
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost")]

        with pytest.raises(httpx.ReadTimeout):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        client._request.side_effect = NotFoundError("no receipt", status_code=404)

        with pytest.raises(hoglake.HoglakeSinkError, match="different receipt evidence") as held:
            s.write(second, kafka_offsets=offsets, commit_key="staged-key")

        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_lost_reused_key_response_holds_when_pinned_generation_changed(self, mock_metrics):
        s, client, catalog, ns, table = self._evidence_sink()
        first, second = self._clock_batches()
        offsets = (("events", 0, 0, 0),)
        digest = hoglake._staged_evidence_digest(second)
        replacement = "0e0b6c8e-0000-0000-0000-000000000099"
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost")]

        with pytest.raises(httpx.ReadTimeout):
            s.write(first, kafka_offsets=offsets, commit_key="staged-key")
        client._request.side_effect = None
        client._request.return_value = {"operation_id": "staged-key", "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [MagicMock(snapshot_id=7, message=f"staged_evidence={digest}")]
        table.table_uuid = replacement

        with pytest.raises(hoglake.HoglakeSinkError) as held:
            s.write(second, kafka_offsets=offsets, commit_key="staged-key")
        assert held.value.generation_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_ordinary_inserted_at_replay_does_not_use_staged_evidence_guard(self, mock_metrics):
        columns = [*_EVENTS_COLUMNS, _col("inserted_at", "timestamptz", 6, 6)]
        s, client, catalog, ns, table = _sink(columns=columns)
        first = pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([datetime(2026, 1, 1, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
            }
        )
        second = pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([datetime(2026, 1, 2, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
            }
        )
        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost"), MagicMock()]

        with pytest.raises(httpx.ReadTimeout):
            s.write(first, kafka_offsets=offsets)
        assert s._prepared_evidence_digest is None
        s.reset_caches()
        assert s.write(second, kafka_offsets=offsets) == 1
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_required_evidence_column_variant_rewrite_refuses_before_prepare(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "variant", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(_cfg(hoglake_allow_python_variant_codec=True), columns=columns)
        s.require_columns(self._TYPES)

        for _attempt in range(2):
            with pytest.raises(hoglake.RequiredColumnsRefusedError, match="would be written as") as held:
                s.write(self._evidence_batch())
            assert held.value.hold_reason == "hoglake_required_columns"
            s.refresh_for_held_retry()

        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_nullable_evidence_holds_when_destination_is_not_null(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6, nullable=False),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        batch = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("inserted_at"),
            pa.field("inserted_at", pa.timestamp("us", tz="UTC"), nullable=True),
            pa.array([None], type=pa.timestamp("us", tz="UTC")),
        )

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="NOT NULL") as held:
            s.write(batch)

        assert held.value.hold_reason == "hoglake_required_columns"
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_not_null_destination_holds_on_missing_or_null_uuid(self, mock_metrics):
        columns = [
            _col("uuid", "string", 1, 1, nullable=False),
            *[c for c in _EVENTS_COLUMNS if c.name != "uuid"],
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        missing = self._evidence_batch().drop_columns(["uuid"])
        explicit_null = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("uuid"),
            pa.field("uuid", pa.string(), nullable=True),
            pa.array([None], type=pa.string()),
        )

        for batch in (missing, explicit_null):
            with pytest.raises(hoglake.RequiredColumnsRefusedError, match="NOT NULL") as held:
                s.write(batch)
            assert held.value.hold_reason == "hoglake_required_columns"

        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_present_in_batch_cannot_be_dropped(self, mock_metrics):
        columns = [c for c in _EVENTS_COLUMNS if c.name != "uuid"] + [
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        table.alter.side_effect = ValidationError("nope", status_code=422)

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="uuid"):
            s.write(self._evidence_batch())

        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_live_numeric_column_holds_before_upload(self, mock_metrics):
        columns = [
            _col("uuid", "long", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        batch = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("uuid"),
            pa.field("uuid", pa.string(), nullable=True),
            pa.array(["0007"], type=pa.string()),
        )

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="cannot be preserved") as held:
            s.write(batch)

        assert held.value.hold_reason == "hoglake_required_columns"
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_live_string_column_preserves_supplied_text(self, mock_metrics):
        columns = [
            _col("uuid", "string", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        batch = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("uuid"),
            pa.field("uuid", pa.string(), nullable=True),
            pa.array(["0007"], type=pa.string()),
        )

        assert s.write(batch) == 1
        table.prepare_append_tables.assert_called_once()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_live_uuid_column_preserves_valid_uuid_text(self, mock_metrics):
        columns = [
            _col("uuid", "uuid", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        batch = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("uuid"),
            pa.field("uuid", pa.string(), nullable=True),
            pa.array(["018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"], type=pa.string()),
        )

        assert s.write(batch) == 1
        table.prepare_append_tables.assert_called_once()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_live_uuid_column_holds(self, mock_metrics):
        columns = [
            _col("uuid", "uuid", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="cannot be preserved") as held:
            s.write(self._evidence_batch())

        assert held.value.hold_reason == "hoglake_required_columns"
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_live_variant_column_holds_before_upload(self, mock_metrics):
        columns = [
            _col("uuid", "variant", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(_cfg(hoglake_allow_python_variant_codec=True), columns=columns)
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        batch = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("uuid"),
            pa.field("uuid", pa.string(), nullable=True),
            pa.array(["018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"], type=pa.string()),
        )

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="cannot be preserved") as held:
            s.write(batch)

        assert held.value.hold_reason == "hoglake_required_columns"
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_refresh_from_string_to_variant_holds_before_upload(self, mock_metrics, monkeypatch):
        string_columns = [
            _col("uuid", "string", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        variant_columns = [_col("uuid", "variant", 1, 1), *string_columns[1:]]
        s, client, catalog, ns, table = _sink(
            _cfg(hoglake_allow_python_variant_codec=True),
            columns=string_columns,
        )
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        _set_info_sequence(
            table,
            [
                _FakeInfo(columns=tuple(string_columns)),
                _FakeInfo(columns=tuple(variant_columns)),
            ],
        )
        original_align = s._evolve_and_align

        def align_then_expire(table_arg, batch_arg, **kwargs):
            aligned = original_align(table_arg, batch_arg, **kwargs)
            s._live_info_read_at = -1e9
            return aligned

        monkeypatch.setattr(s, "_evolve_and_align", align_then_expire)
        batch = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("uuid"),
            pa.field("uuid", pa.string(), nullable=True),
            pa.array(["018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"], type=pa.string()),
        )

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="cannot be preserved") as held:
            s.write(batch, kafka_offsets=(("events_json", 0, 0, 0),))

        assert held.value.hold_reason == "hoglake_required_columns"
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_required_uuid_alignment_retry_refresh_to_variant_holds_before_upload(self, mock_metrics):
        string_columns = [
            _col("uuid", "string", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        variant_columns = [_col("uuid", "variant", 1, 1), *string_columns[1:]]
        s, client, catalog, ns, table = _sink(
            _cfg(hoglake_allow_python_variant_codec=True),
            columns=string_columns,
        )
        s.require_columns(self._TYPES)
        s.require_columns_when_present(("uuid",))
        _set_info_sequence(
            table,
            [
                _FakeInfo(columns=tuple(string_columns)),
                _FakeInfo(columns=tuple(variant_columns)),
            ],
        )
        table.prepare_append_tables.side_effect = ValidationError(
            "prepared Parquet columns differ from destination", status_code=422
        )
        batch = self._evidence_batch().set_column(
            self._evidence_batch().schema.get_field_index("uuid"),
            pa.field("uuid", pa.string(), nullable=True),
            pa.array(["018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"], type=pa.string()),
        )

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="cannot be preserved") as held:
            s.write(batch, kafka_offsets=(("events_json", 0, 0, 0),))

        assert held.value.hold_reason == "hoglake_required_columns"
        assert table.prepare_append_tables.call_count == 1
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_prepare_staged_generation_drops_unwritable_columns_before_create(self, mock_metrics):
        s, client, catalog, ns, table = _sink()
        ns.table.side_effect = NotFoundError("not found", status_code=404)
        schema = pa.schema(
            [
                pa.field("team_id", pa.int64()),
                pa.field("_hog_internal", pa.string()),
                pa.field("x" * 129, pa.string()),
                pa.field("ok", pa.string()),
            ]
        )

        assert s.prepare_staged_generation(schema) == TABLE_UUID

        created_schema = ns.create_table.call_args.args[1]
        assert created_schema.names == ["team_id", "ok", "_inserted_at"]

    @patch("millpond.hoglake.metrics")
    def test_alignment_retry_refreshed_schema_missing_evidence_refuses_before_upload(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        _set_info_sequence(
            table,
            [_FakeInfo(columns=tuple(columns)), _FakeInfo(columns=tuple(_EVENTS_COLUMNS))],
        )
        table.prepare_append_tables.side_effect = ValidationError(
            "prepared Parquet columns differ from destination", status_code=422
        )

        with pytest.raises(hoglake.RequiredColumnsRefusedError, match="missing or would be dropped"):
            s.write(self._evidence_batch())

        assert table.prepare_append_tables.call_count == 1
        catalog.commit_prepared.assert_not_called()


class TestStagedPreparedReconciliation:
    @staticmethod
    def _columns():
        return [
            _col("uuid", "string", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]

    def _conversion(self):
        conversion = staged.convert([b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}'])
        assert conversion.table is not None
        return conversion

    @patch("millpond.hoglake.metrics")
    def test_lost_response_then_receipt_confirmation_skips_resend(self, mock_metrics):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            if len(lookup_calls) > 1:
                return ()
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        assert inner._prepared is not None
        key = inner._prepared["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [
            SimpleNamespace(snapshot_id=7, message=f"staged_evidence={inner._prepared_evidence_digest}")
        ]

        assert sink.write(conversion.table, kafka_offsets=offsets) == 1

        assert len(lookup_calls) == 2
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert inner._prepared is None

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_lost_response_then_recreated_table_holds_without_commit(self, mock_metrics, mock_server, mock_time):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        recreated = "0e0b6c8e-0000-0000-0000-000000000099"
        columns = self._columns()

        def lost_response(*_args, **_kwargs):
            _set_info(table, _FakeInfo(columns=tuple(columns), table_uuid=recreated))
            table.table_uuid = recreated
            raise httpx.ReadTimeout("response lost")

        catalog.commit_prepared.side_effect = lost_response
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        kafka = MagicMock()

        with pytest.raises(staged.StagingGenerationHeld):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                1,
                {("events_json", 0): (0, 0)},
                1.0,
            )

        kafka.commit.assert_not_called()
        assert inner._prepared is not None
        assert catalog.commit_prepared.call_count == 1
        assert table.prepare_append_tables.call_count == 1
        assert len(lookup_calls) == 1

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_prepared_recreation_during_receipt_lookup_holds_without_commit(self, mock_metrics, mock_server, mock_time):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        key = inner._prepared["idempotency_key"]
        replacement = "0e0b6c8e-0000-0000-0000-000000000099"

        def receipt_request(method, path, **kwargs):
            if path.endswith("/" + key):
                table.table_uuid = replacement
                _set_info(table, _FakeInfo(columns=tuple(self._columns()), table_uuid=replacement))
                return {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
            raise AssertionError((method, path))

        client._request.side_effect = receipt_request
        kafka = MagicMock()

        with pytest.raises(staged.StagingGenerationHeld):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                1,
                {("events_json", 0): (0, 0)},
                1.0,
            )

        kafka.commit.assert_not_called()
        assert inner._prepared is not None
        assert catalog.commit_prepared.call_count == 1
        assert table.prepare_append_tables.call_count == 1

    def test_reconcile_prepared_missing_destination_does_not_create_table(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)

        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        inner.reset_caches()
        ns.table.side_effect = NotFoundError("missing", status_code=404)

        with pytest.raises(hoglake.HoglakeSinkError, match="live destination table is missing"):
            inner.reconcile_prepared(offsets)

        ns.create_table.assert_not_called()
        assert inner._prepared is not None

    def test_reconcile_prepared_recreation_during_receipt_lookup_keeps_prepared_state(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        key = inner._prepared["idempotency_key"]
        replacement = "0e0b6c8e-0000-0000-0000-000000000099"

        def receipt_request(method, path, **kwargs):
            if path.endswith("/" + key):
                table.table_uuid = replacement
                _set_info(table, _FakeInfo(columns=tuple(self._columns()), table_uuid=replacement))
                return {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
            raise AssertionError((method, path))

        client._request.side_effect = receipt_request

        assert inner.reconcile_prepared(offsets) is None

        assert inner._prepared is not None
        assert inner._table is None

    def test_reconcile_staged_receipt_recreation_during_receipt_lookup_refuses(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        key = "staged-key"
        replacement = "0e0b6c8e-0000-0000-0000-000000000099"

        def receipt_request(method, path, **kwargs):
            if path.endswith("/" + key):
                table.table_uuid = replacement
                _set_info(table, _FakeInfo(columns=tuple(self._columns()), table_uuid=replacement))
                return {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
            raise AssertionError((method, path))

        client._request.side_effect = receipt_request

        assert inner.reconcile_staged_receipt(key, expected_table_uuid=TABLE_UUID) is False

        assert inner._table is None

    def test_reconcile_staged_receipt_missing_destination_after_receipt_lookup_refuses(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        key = "staged-key"
        live_calls = 0

        def live_request(method, path, **kwargs):
            nonlocal live_calls
            live_calls += 1
            if live_calls == 1:
                return {"table_uuid": TABLE_UUID}
            raise NotFoundError("missing", status_code=404)

        ns._catalog._client._request.side_effect = live_request
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}

        with pytest.raises(hoglake.HoglakeSinkError, match="live destination table is missing"):
            inner.reconcile_staged_receipt(key, expected_table_uuid=TABLE_UUID)

    def test_unknown_receipt_confirmation_fails_closed_without_resend(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            if len(lookup_calls) > 1:
                return ()
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        client._request.side_effect = httpx.ReadTimeout("receipt confirmation timed out")

        with pytest.raises(hoglake.HoglakeSinkError, match="could not confirm commit receipt"):
            sink.write(conversion.table, kafka_offsets=offsets)

        assert len(lookup_calls) == 2
        assert catalog.commit_prepared.call_count == 1
        assert table.prepare_append_tables.call_count == 1
        assert inner._prepared is not None

    @pytest.mark.parametrize(
        "receipt",
        [
            {},
            {"operation_id": None, "snapshot_id": 7, "schema_version": 1},
            {"operation_id": 7, "snapshot_id": 7, "schema_version": 1},
            {"operation_id": "other", "snapshot_id": 7, "schema_version": 1},
            {"operation_id": "key", "snapshot_id": 7},
            {"operation_id": "key", "schema_version": 1},
            {"operation_id": "key", "snapshot_id": True, "schema_version": 1},
            {"operation_id": "key", "snapshot_id": -1, "schema_version": 1},
            {"operation_id": "key", "snapshot_id": "7", "schema_version": 1},
            {"operation_id": "key", "snapshot_id": 7, "schema_version": False},
            {"operation_id": "key", "snapshot_id": 7, "schema_version": -1},
            {"operation_id": "key", "snapshot_id": 7, "schema_version": 1.0},
        ],
    )
    def test_malformed_receipt_200_fails_closed_without_resend(self, receipt):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            if len(lookup_calls) > 1:
                return ()
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        key = inner._prepared["idempotency_key"]
        body = {**receipt}
        if body.get("operation_id") == "key":
            body["operation_id"] = key
        client._request.side_effect = None
        client._request.return_value = body

        with pytest.raises(hoglake.HoglakeSinkError, match="malformed commit receipt"):
            sink.write(conversion.table, kafka_offsets=offsets)

        assert len(lookup_calls) == 2
        assert catalog.commit_prepared.call_count == 1
        assert table.prepare_append_tables.call_count == 1
        assert inner._prepared is not None

    @patch("millpond.hoglake.metrics")
    def test_staged_fresh_sink_reconciles_durable_receipt_after_source_expiry(self, mock_metrics):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            if len(lookup_calls) > 1:
                return ()
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)
        assert sink.write(conversion.table, kafka_offsets=offsets) == 1
        key = catalog.commit_prepared.call_args.args[0]["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            fresh_inner = hoglake.HoglakeSink(_cfg())
        fresh_sink = staged.StagedSink(fresh_inner, receipt_lookup=lookup)

        assert fresh_sink.write(conversion.table, kafka_offsets=offsets) == 0
        assert len(lookup_calls) == 2
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert fresh_sink.last_write_was_replay() is True

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_staged_fresh_sink_replay_commits_kafka_offsets_without_upload(self, mock_metrics, mock_server, mock_time):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            if len(lookup_calls) > 1:
                return ()
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)
        assert sink.write(conversion.table, kafka_offsets=offsets) == 1
        key = catalog.commit_prepared.call_args.args[0]["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            fresh_inner = hoglake.HoglakeSink(_cfg())
        fresh_sink = staged.StagedSink(fresh_inner, receipt_lookup=lambda keys: ())
        kafka = MagicMock()

        main._flush(
            fresh_sink,
            _cfg(),
            kafka,
            conversion.table,
            100,
            1,
            {("events_json", 0): (0, 0)},
            1.0,
        )

        kafka.commit.assert_called_once()
        assert len(lookup_calls) == 1
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert ns.create_table.call_count == 0
        mock_metrics.records_written_total.inc.assert_called_once_with(0)

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_staged_fresh_sink_recreated_table_does_not_confirm_old_receipt(self, mock_metrics, mock_server, mock_time):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        offsets = (("events_json", 0, 0, 0),)
        assert sink.write(conversion.table, kafka_offsets=offsets) == 1
        old_key = catalog.commit_prepared.call_args.args[0]["idempotency_key"]

        def receipt_request(method, path):
            if path.endswith("/" + old_key):
                return {"operation_id": old_key, "snapshot_id": 7, "schema_version": 1}
            raise NotFoundError("no receipt", status_code=404)

        client._request.side_effect = receipt_request
        recreated = "0e0b6c8e-0000-0000-0000-000000000099"
        columns = self._columns()
        _set_info(table, _FakeInfo(columns=tuple(columns), table_uuid=recreated))
        table.table_uuid = recreated
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            fresh_inner = hoglake.HoglakeSink(_cfg())
        fresh_sink = staged.StagedSink(fresh_inner, receipt_lookup=lambda keys: ())
        kafka = MagicMock()

        with pytest.raises(staged.StagingEvidenceHeld):
            main._flush(
                fresh_sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                1,
                {("events_json", 0): (0, 0)},
                1.0,
            )

        kafka.commit.assert_not_called()
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert ns.create_table.call_count == 0

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_staged_replay_rejects_ordinary_filtered_publication_receipt(self, mock_metrics, mock_server, mock_time):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        offsets = (("events_json", 0, 0, 0),)
        ordinary_batch = pa.table({"uuid": ["a"], "event": ["e"], "team_id": [7], "properties": ["{}"]})
        assert inner.write(ordinary_batch, kafka_offsets=offsets) == 1
        ordinary_key = catalog.commit_prepared.call_args.args[0]["idempotency_key"]

        def receipt_request(method, path):
            if path.endswith("/" + ordinary_key):
                return {"operation_id": ordinary_key, "snapshot_id": 7, "schema_version": 1}
            raise NotFoundError("no receipt", status_code=404)

        client._request.side_effect = receipt_request
        conversion = self._conversion()
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            return ()

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        kafka = MagicMock()
        with pytest.raises(staged.StagingEvidenceHeld):
            main._flush(sink, _cfg(), kafka, conversion.table, 100, 1, {("events_json", 0): (0, 0)}, 1.0)

        kafka.commit.assert_not_called()
        assert len(lookup_calls) == 1
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        identities = staged._staged_identities(conversion.table, TABLE_UUID)
        staged_key = inner.staged_commit_key(TABLE_UUID, offsets, identities)
        assert staged_key is not None and staged_key != ordinary_key

    def test_staged_commit_key_verifier_binds_planned_copies_and_rejects_ordinary(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        sink = staged.StagedSink(inner, receipt_lookup=lambda keys: ())
        scope = MagicMock(generation=TABLE_UUID, stream_identity=None)
        offsets = (("events_json", 0, 0, 1),)
        planned = [
            SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1"),
            SimpleNamespace(topic="events_json", partition=0, offset=1, team_id=7, source_id="s1", copy_id="c2"),
        ]
        key = sink.commit_key(scope, offsets, planned_copies=planned)
        assert key is not None
        assert sink.commit_key_matches(scope, offsets, planned, key)
        ordinary = inner._flush_key(TABLE_UUID, offsets)
        assert key != ordinary
        assert not sink.commit_key_matches(scope, offsets, planned, ordinary)
        other = [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")]
        assert not sink.commit_key_matches(scope, offsets, other, key)
        assert not sink.commit_key_matches(scope, offsets, planned, None)
        ranges = [SimpleNamespace(topic="events_json", partition=0, first=0, last=1)]
        assert sink.commit_key(scope, ranges, planned_copies=planned) == key
        assert sink.commit_key_matches(scope, ranges, planned, key)

    def test_staged_explicit_commit_key_replays_fresh_sink_receipt(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        scope = MagicMock(generation=TABLE_UUID, stream_identity=None)
        offsets = (("events_json", 0, 0, 0),)
        planned = [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")]
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [
                staged.Receipt(7, TABLE_UUID, "s1", "c1", datetime(2026, 3, 1, tzinfo=UTC), 1)
            ],
        )
        planned_key = sink.commit_key(scope, offsets, planned_copies=planned)
        assert planned_key is not None
        assert (
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=planned_key,
                commit_plan=planned,
            )
            == 1
        )
        payload = catalog.commit_prepared.call_args.args[0]
        assert payload["idempotency_key"] == planned_key

        client._request.side_effect = None
        client._request.return_value = {"operation_id": planned_key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=payload["message"])]
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            fresh_inner = hoglake.HoglakeSink(_cfg())
        lookup_calls = []
        fresh_sink = staged.StagedSink(
            fresh_inner,
            receipt_lookup=lambda keys: (
                lookup_calls.append(tuple(keys))
                or [staged.Receipt(7, TABLE_UUID, "s1", "c1", datetime(2026, 3, 1, tzinfo=UTC), 1)]
            ),
        )
        assert (
            fresh_sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=planned_key,
                commit_plan=planned,
                expected_table_uuid=TABLE_UUID,
            )
            == 0
        )
        assert lookup_calls
        assert fresh_sink.last_write_was_replay() is True
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert ns.create_table.call_count == 0

    def test_staged_explicit_commit_key_recovery_holds_on_changed_active_clock(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        scope = MagicMock(generation=TABLE_UUID, stream_identity=None)
        offsets = (("events_json", 0, 0, 0),)
        planned = [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")]
        original_clock = datetime(2026, 3, 1, tzinfo=UTC)
        changed_clock = datetime(2026, 3, 2, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", original_clock, 1)],
        )
        planned_key = sink.commit_key(scope, offsets, planned_copies=planned)
        assert planned_key is not None
        assert (
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=planned_key,
                commit_plan=planned,
            )
            == 1
        )
        payload = catalog.commit_prepared.call_args.args[0]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": planned_key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=payload["message"])]
        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            fresh_inner = hoglake.HoglakeSink(_cfg())
        fresh_sink = staged.StagedSink(
            fresh_inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", changed_clock, 1)],
        )
        with pytest.raises(staged.StagingEvidenceHeld, match="stored staged publication evidence does not match"):
            fresh_sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=planned_key,
                commit_plan=planned,
                expected_table_uuid=TABLE_UUID,
            )
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    def test_staged_explicit_ordinary_commit_key_is_rejected_before_lookup(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        offsets = (("events_json", 0, 0, 0),)
        ordinary_batch = pa.table({"uuid": ["a"], "event": ["e"], "team_id": [7], "properties": ["{}"]})
        assert inner.write(ordinary_batch, kafka_offsets=offsets) == 1
        ordinary_key = inner._flush_key(TABLE_UUID, offsets)
        conversion = self._conversion()
        planned = [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")]
        lookup_calls = []
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or (),
        )
        with pytest.raises(staged.StagingEvidenceHeld, match="does not match"):
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=ordinary_key,
                commit_plan=planned,
            )
        assert lookup_calls == []

    def test_staged_explicit_commit_key_without_plan_is_rejected_before_lookup(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 0),)
        lookup_calls = []
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or (),
        )
        with pytest.raises(staged.StagingEvidenceHeld, match="exact verified copy plan"):
            sink.write(conversion.table, kafka_offsets=offsets, commit_key="staged-key")
        assert lookup_calls == []

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_malformed_receipt_200_with_expired_evidence_does_not_advance_offsets(
        self, mock_metrics, mock_server, mock_time
    ):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            if len(lookup_calls) > 1:
                return ()
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        key = inner._prepared["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7}

        kafka = MagicMock()
        with pytest.raises(hoglake.HoglakeSinkError, match="malformed commit receipt"):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                1,
                {("events_json", 0): (0, 0)},
                1.0,
            )

        kafka.commit.assert_not_called()
        assert len(lookup_calls) == 2
        assert catalog.commit_prepared.call_count == 1
        assert inner._prepared is not None

    def test_failed_send_before_publication_holds_without_resend_when_evidence_expired(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ConnectError("connect failed")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            if len(lookup_calls) > 1:
                return ()
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ConnectError):
            sink.write(conversion.table, kafka_offsets=offsets)
        client._request.side_effect = NotFoundError("no receipt", status_code=404)

        with pytest.raises(staged.StagingEvidenceHeld, match="missing_receipt=1"):
            sink.write(conversion.table, kafka_offsets=offsets)

        assert catalog.commit_prepared.call_count == 1
        assert table.prepare_append_tables.call_count == 1
        assert inner._prepared is not None

    def test_failed_send_before_publication_resends_only_with_active_evidence(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [
            httpx.ConnectError("connect failed"),
            MagicMock(snapshot_id=7, schema_version=1),
        ]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup_calls = []

        def lookup(keys):
            lookup_calls.append(tuple(keys))
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)

        with pytest.raises(httpx.ConnectError):
            sink.write(conversion.table, kafka_offsets=offsets)
        client._request.side_effect = NotFoundError("no receipt", status_code=404)

        assert sink.write(conversion.table, kafka_offsets=offsets) == 1

        assert len(lookup_calls) == 2
        assert catalog.commit_prepared.call_count == 2
        assert table.prepare_append_tables.call_count == 1
        assert inner._prepared is None

    def test_probe_other_handle(self):
        inner, _client, _catalog, _ns, table = _sink(columns=self._columns())
        probe_ns = MagicMock()
        probe_ns._path.side_effect = lambda suffix="": "/catalogs/test/namespaces/analytics" + suffix
        probe_ns._catalog._client._request.return_value = {"table_uuid": TABLE_UUID}
        inner._table = table
        table.info.side_effect = AssertionError("active writer handle must not be read")

        with patch("millpond.hoglake._namespace_handle", return_value=probe_ns):
            assert inner.live_staged_generation() == TABLE_UUID

        probe_ns._catalog._client._request.assert_called_once_with(
            "GET",
            "/catalogs/test/namespaces/analytics/tables/events",
            params={"totals": "false"},
        )

    def test_staged_explicit_commit_key_rejects_wrong_range_stream_or_plan_before_lookup(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 0),)
        planned = [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")]
        scope = SimpleNamespace(generation=TABLE_UUID, stream_identity="stream-1")
        lookup_calls = []
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or (),
        )
        key = sink.commit_key(scope, offsets, planned_copies=planned)
        assert key is not None
        assert key != sink.commit_key(
            SimpleNamespace(generation=TABLE_UUID, stream_identity="stream-2"),
            offsets,
            planned_copies=planned,
        )

        for write_offsets, write_stream, write_plan in (
            ((("events_json", 0, 1, 1),), "stream-1", planned),
            (offsets, "stream-2", planned),
            (
                offsets,
                "stream-1",
                [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c2")],
            ),
        ):
            with pytest.raises(staged.StagingEvidenceHeld, match="does not match"):
                sink.write(
                    conversion.table,
                    kafka_offsets=write_offsets,
                    commit_key=key,
                    commit_plan=write_plan,
                    stream_identity=write_stream,
                )
        assert lookup_calls == []

    def test_staged_receipt_miss_publishes_pinned_generation_and_requires_all_rows(self):
        inner, _client, catalog, _ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        offsets = (("events_json", 0, 0, 0),)
        assert (
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                expected_table_uuid=TABLE_UUID,
                require_all_rows=True,
            )
            == 1
        )
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        payload = catalog.commit_prepared.call_args.args[0]
        assert payload["appends"][0]["expected_table_uuid"] == TABLE_UUID

    def test_staged_pinned_generation_mismatch_refuses_before_prepare(self):
        inner, _client, catalog, _ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        other_uuid = "0e0b6c8e-0000-0000-0000-000000000099"
        with pytest.raises(hoglake.HoglakeSinkError, match="pins"):
            inner.write(
                conversion.table,
                kafka_offsets=(("events_json", 0, 0, 0),),
                expected_table_uuid=other_uuid,
                require_all_rows=True,
            )
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_staged_pinned_binding_drop_after_receipt_miss_does_not_create_table(self):
        inner, _client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)

        def lookup(keys):
            ns.table.side_effect = NotFoundError("missing", status_code=404)
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1) for _ in keys]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        with pytest.raises(staged.StagingGenerationHeld, match="missing"):
            sink.write(
                conversion.table,
                kafka_offsets=(("events_json", 0, 0, 0),),
                expected_table_uuid=TABLE_UUID,
            )
        ns.create_table.assert_not_called()
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_staged_receipt_miss_derives_key_and_decodes_rows_once(self):
        inner, _client, catalog, _ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        real_row_keys = staged._row_keys
        calls = []

        def spy(table_arg, generation):
            calls.append(generation)
            return real_row_keys(table_arg, generation)

        with patch("millpond.staged._row_keys", side_effect=spy):
            assert (
                sink.write(
                    conversion.table,
                    kafka_offsets=(("events_json", 0, 0, 0),),
                    expected_table_uuid=TABLE_UUID,
                )
                == 1
            )
        assert calls == [TABLE_UUID]
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    def test_staged_explicit_commit_key_rejects_old_four_field_plan(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 0),)
        scope = SimpleNamespace(generation=TABLE_UUID, stream_identity=None)
        valid_plan = [
            SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")
        ]
        old_plan = [SimpleNamespace(topic="events_json", partition=0, offset=0, copy_id="c1")]
        lookup_calls = []
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or (),
        )
        key = sink.commit_key(scope, offsets, planned_copies=valid_plan)
        assert key is not None
        assert sink.commit_key(scope, offsets, planned_copies=old_plan) is None
        assert sink.commit_key_matches(scope, offsets, old_plan, key) is False
        with pytest.raises(staged.StagingEvidenceHeld, match="full"):
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=key,
                commit_plan=old_plan,
            )
        assert lookup_calls == []

    def test_staged_explicit_commit_key_rejects_same_copy_id_under_other_team_or_source(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 0),)
        scope = SimpleNamespace(generation=TABLE_UUID, stream_identity=None)
        lookup_calls = []
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or (),
        )
        for team_id, source_id in ((8, "s1"), (7, "s2")):
            wrong_plan = [
                SimpleNamespace(
                    topic="events_json",
                    partition=0,
                    offset=0,
                    team_id=team_id,
                    source_id=source_id,
                    copy_id="c1",
                )
            ]
            key = sink.commit_key(scope, offsets, planned_copies=wrong_plan)
            assert key is not None
            with pytest.raises(staged.StagingEvidenceHeld, match="copy plan does not match"):
                sink.write(
                    conversion.table,
                    kafka_offsets=offsets,
                    commit_key=key,
                    commit_plan=wrong_plan,
                )
        assert lookup_calls == []

    def test_staged_explicit_commit_key_accepts_full_identity_tuples(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 0),)
        scope = SimpleNamespace(generation=TABLE_UUID, stream_identity=None)
        plan = [("events_json", 0, 0, 7, "s1", "c1")]
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        key = sink.commit_key(scope, offsets, planned_copies=plan)
        assert key is not None
        assert sink.commit_key_matches(scope, offsets, plan, key)
        assert (
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=key,
                commit_plan=plan,
            )
            == 1
        )

    def test_staged_explicit_commit_key_rejects_plan_copy_ids_that_do_not_match_rows(self):
        inner, _client, _catalog, _ns, _table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 0),)
        planned = [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")]
        wrong_plan = [
            SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c2")
        ]
        scope = SimpleNamespace(generation=TABLE_UUID, stream_identity=None)
        lookup_calls = []
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: lookup_calls.append(tuple(keys)) or (),
        )
        key = sink.commit_key(scope, offsets, planned_copies=wrong_plan)
        assert key is not None
        with pytest.raises(staged.StagingEvidenceHeld, match="copy plan does not match"):
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=key,
                commit_plan=wrong_plan,
            )
        assert lookup_calls == []
        assert sink.commit_key_matches(scope, offsets, planned, key) is False

    def test_reconcile_prepared_requires_matching_snapshot_evidence(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        changed_clock = datetime(2026, 3, 2, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        offsets = (("events_json", 0, 0, 0),)
        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        key = inner._prepared["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        changed_digest = staged.staged_evidence_digest([((7, TABLE_UUID, "s1", "c1"), 1, changed_clock)])
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=f"staged_evidence={changed_digest}")]
        with pytest.raises(hoglake.HoglakeSinkError, match="does not match this prepared payload") as held:
            inner.reconcile_prepared(offsets)
        assert held.value.staged_evidence_changed is True
        assert inner._prepared is not None

        catalog.snapshots.return_value = [
            SimpleNamespace(snapshot_id=7, message=f"staged_evidence={inner._prepared_evidence_digest}")
        ]
        assert inner.reconcile_prepared(offsets) == 1
        assert inner._prepared is None

    def test_reconcile_prepared_retains_payload_when_evidence_read_times_out(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        offsets = (("events_json", 0, 0, 0),)
        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        key = inner._prepared["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.side_effect = [
            httpx.ReadTimeout("snapshot timeout"),
            [SimpleNamespace(snapshot_id=7, message=f"staged_evidence={inner._prepared_evidence_digest}")],
        ]
        with pytest.raises(hoglake.HoglakeSinkError, match="could not verify stored staged publication evidence"):
            inner.reconcile_prepared(offsets)
        assert inner._prepared is not None
        assert inner.reconcile_prepared(offsets) == 1
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1

    def test_staged_post_replay_rechecks_live_generation(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        batch = pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([datetime(2026, 1, 1, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array([1], type=pa.int16()),
            }
        )
        offsets = (("events", 0, 0, 0),)
        key = "staged-key"
        catalog.commit_prepared.side_effect = [
            httpx.ReadTimeout("response lost"),
            MagicMock(snapshot_id=7, schema_version=1),
        ]
        with pytest.raises(httpx.ReadTimeout):
            inner.write(batch, kafka_offsets=offsets, commit_key=key)
        replacement = "0e0b6c8e-0000-0000-0000-000000000099"
        table.table_uuid = replacement
        with pytest.raises(hoglake.HoglakeSinkError, match="generation changed") as held:
            inner.write(batch, kafka_offsets=offsets, commit_key=key)
        assert held.value.generation_changed is True
        assert inner._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 2

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_prepared_evidence_timeout_holds_through_flush_and_retries_without_upload(
        self, mock_metrics, mock_server, mock_time
    ):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1) for _ in keys],
        )
        offsets = (("events_json", 0, 0, 0),)
        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        key = inner._prepared["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        snapshot_calls = {"count": 0}

        def snapshots(*args, **kwargs):
            snapshot_calls["count"] += 1
            if snapshot_calls["count"] == 1:
                raise httpx.ReadTimeout("snapshot timeout")
            return [SimpleNamespace(snapshot_id=7, message=f"staged_evidence={inner._prepared_evidence_digest}")]

        catalog.snapshots.side_effect = snapshots
        kafka = MagicMock()
        with pytest.raises(staged.StagingEvidenceHeld):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                1,
                {("events_json", 0): (0, 0)},
                1.0,
            )
        kafka.commit.assert_not_called()
        assert inner._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        main._flush(
            sink,
            _cfg(),
            kafka,
            conversion.table,
            100,
            1,
            {("events_json", 0): (0, 0)},
            1.0,
        )
        kafka.commit.assert_called_once()
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert snapshot_calls["count"] == 2

    def test_reused_key_evidence_recreation_holds_before_success(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        batch = pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([datetime(2026, 1, 1, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array([1], type=pa.int16()),
            }
        )
        offsets = (("events", 0, 0, 0),)
        key = "staged-key"
        digest = hoglake._staged_evidence_digest(batch)
        catalog.commit_prepared.side_effect = [
            ValidationError(
                "validation",
                status_code=422,
                detail="idempotency_key reused with a different request",
            )
        ]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        replacement = "0e0b6c8e-0000-0000-0000-000000000099"

        def snapshots(*args, **kwargs):
            table.table_uuid = replacement
            return [SimpleNamespace(snapshot_id=7, message=f"staged_evidence={digest}")]

        catalog.snapshots.side_effect = snapshots
        with pytest.raises(hoglake.HoglakeSinkError, match="generation changed") as held:
            inner.write(batch, kafka_offsets=offsets, commit_key=key)
        assert held.value.generation_changed is True
        assert inner._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_corrected_receipt_releases_reused_key_prepared_replay(self, mock_metrics):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        scope = SimpleNamespace(generation=TABLE_UUID, stream_identity=None)
        offsets = (("events_json", 0, 0, 0),)
        planned = [SimpleNamespace(topic="events_json", partition=0, offset=0, team_id=7, source_id="s1", copy_id="c1")]
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)
        current_clock = {"value": clock_b}
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [
                staged.Receipt(7, TABLE_UUID, "s1", "c1", current_clock["value"], 1) for _ in keys
            ],
        )
        key = sink.commit_key(scope, offsets, planned_copies=planned)
        assert key is not None
        digest_a = staged.staged_evidence_digest([((7, TABLE_UUID, "s1", "c1"), 1, clock_a)])
        receipt_available = {"value": False}

        def commit(*args, **kwargs):
            receipt_available["value"] = True
            raise ValidationError(
                "validation",
                status_code=422,
                detail="idempotency_key reused with a different request",
            )

        def request(method, path, **kwargs):
            if not receipt_available["value"]:
                raise NotFoundError("no receipt", status_code=404)
            return {"operation_id": key, "snapshot_id": 7, "schema_version": 1}

        catalog.commit_prepared.side_effect = commit
        client._request.side_effect = request
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=f"staged_evidence={digest_a}")]
        with pytest.raises(staged.StagingEvidenceHeld, match="does not match"):
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=key,
                commit_plan=planned,
                expected_table_uuid=TABLE_UUID,
            )
        assert inner._prepared is not None
        assert inner._prepared_reused_key == key
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        current_clock["value"] = clock_a
        assert (
            sink.write(
                conversion.table,
                kafka_offsets=offsets,
                commit_key=key,
                commit_plan=planned,
                expected_table_uuid=TABLE_UUID,
            )
            == 0
        )
        assert sink.last_write_was_replay() is True
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        mock_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="already_published")
        assert _orphans(mock_metrics) == [("already_published", 1)]

    def test_staged_evidence_aware_write_skips_plain_receipt_probe(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock, 1)],
        )
        probe_calls = []
        original_probe = inner.reconcile_staged_receipt

        def probe(commit_key, *, expected_table_uuid=None):
            probe_calls.append((commit_key, expected_table_uuid))
            return original_probe(commit_key, expected_table_uuid=expected_table_uuid)

        inner.reconcile_staged_receipt = probe
        assert sink.write(conversion.table, kafka_offsets=(("events_json", 0, 0, 0),)) == 1
        assert probe_calls == []

    def test_staged_prepared_receipt_requires_current_staged_key(self):
        inner, _client, catalog, _ns, table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = [
            httpx.ReadTimeout("response lost"),
            MagicMock(snapshot_id=7, schema_version=1),
        ]
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        lookup = lambda keys: [
            staged.Receipt(int(key.team_id), key.target_generation, key.source_id, key.copy_id, clock, 1)
            for key in keys
        ]
        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        offsets = (("events_json", 0, 0, 0),)
        first = staged.convert([b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}'])
        assert first.table is not None
        with pytest.raises(httpx.ReadTimeout):
            sink.write(first.table, kafka_offsets=offsets)
        prepared_key = inner._prepared["idempotency_key"]
        second = staged.convert([b'{"uuid":"b","event":"e","team_id":7,"source_id":"s1","copy_id":"c2"}'])
        assert second.table is not None
        assert sink.write(second.table, kafka_offsets=offsets) == 1
        assert table.prepare_append_tables.call_count == 2
        assert catalog.commit_prepared.call_count == 2
        assert catalog.commit_prepared.call_args.args[0]["idempotency_key"] != prepared_key

    def test_hoglake_pre_submit_flag_is_false_after_lost_commit_response(self):
        inner, _client, catalog, _ns, _table = _sink(columns=self._columns())
        catalog.commit_prepared.side_effect = httpx.ReadTimeout("response lost")
        with pytest.raises(httpx.ReadTimeout):
            inner.write(
                pa.table({"uuid": ["a"], "event": ["e"], "team_id": [7], "properties": ["{}"]}),
                kafka_offsets=(("events_json", 0, 0, 0),),
            )
        assert inner.last_write_was_pre_submit() is False


class TestValidateCommitReceipt:
    def test_accepts_complete_receipt_for_exact_operation(self):
        receipt = {"operation_id": "op-1", "snapshot_id": 0, "schema_version": 0, "ended_files": []}
        assert hoglake.validate_commit_receipt(receipt, expected_operation_id="op-1")

    @pytest.mark.parametrize(
        "receipt",
        [
            None,
            [],
            "receipt",
            {},
            {"operation_id": None, "snapshot_id": 1, "schema_version": 1},
            {"operation_id": 1, "snapshot_id": 1, "schema_version": 1},
            {"operation_id": "op-2", "snapshot_id": 1, "schema_version": 1},
            {"operation_id": "op-1", "snapshot_id": 1},
            {"operation_id": "op-1", "schema_version": 1},
            {"operation_id": "op-1", "snapshot_id": True, "schema_version": 1},
            {"operation_id": "op-1", "snapshot_id": -1, "schema_version": 1},
            {"operation_id": "op-1", "snapshot_id": 1.0, "schema_version": 1},
            {"operation_id": "op-1", "snapshot_id": "1", "schema_version": 1},
            {"operation_id": "op-1", "snapshot_id": 1, "schema_version": False},
            {"operation_id": "op-1", "snapshot_id": 1, "schema_version": -1},
            {"operation_id": "op-1", "snapshot_id": 1, "schema_version": "1"},
        ],
    )
    def test_rejects_malformed_or_mismatched_receipt(self, receipt):
        assert not hoglake.validate_commit_receipt(receipt, expected_operation_id="op-1")


class TestStagedEvidenceReview:
    @staticmethod
    def _columns():
        return [
            _col("uuid", "string", 1, 1),
            _col("event", "string", 2, 2),
            _col("team_id", "long", 3, 3),
            _col("properties", "string", 4, 4),
            _col("_inserted_at", "timestamptz", 5, 5),
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]

    def _conversion(self):
        conversion = staged.convert(
            [
                b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}',
                b'{"uuid":"b","event":"e","team_id":7,"source_id":"s2","copy_id":"c2"}',
            ]
        )
        assert conversion.table is not None
        return conversion

    def test_reconcile_staged_receipt_rechecks_generation_after_stored_evidence(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        key = "staged-key"
        batch = pa.table(
            {
                "inserted_at": pa.array([datetime(2026, 3, 1, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array([1], type=pa.int16()),
            }
        )
        digest = hoglake._staged_evidence_digest(batch)
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=f"staged_evidence={digest}")]
        replacement = "0e0b6c8e-0000-0000-0000-000000000099"
        live_calls = []

        def table_request(method, path, **kwargs):
            live_calls.append(path)
            return {"table_uuid": TABLE_UUID if len(live_calls) < 3 else replacement}

        ns._catalog._client._request.side_effect = table_request
        assert inner.reconcile_staged_receipt_with_evidence(key, batch, expected_table_uuid=TABLE_UUID) is False
        assert len(live_calls) == 3
        assert inner._table is None

    def test_partial_lookup_with_changed_clock_holds_before_publication(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        changed = datetime(2026, 3, 2, tzinfo=UTC)

        def lookup(keys):
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", changed, 1) for key in keys if key.source_id == "s1"]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        with pytest.raises(staged.StagingEvidenceHeld):
            sink.write(conversion.table, kafka_offsets=offsets)
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_conflicting_partial_evidence_holds_even_with_confirmed_receipt(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)
        key = inner.staged_commit_key(TABLE_UUID, offsets, (("7", "s1", "c1"), ("7", "s2", "c2")))
        assert key is not None
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}

        def lookup(keys):
            return [
                staged.Receipt(7, TABLE_UUID, "s1", "c1", clock_a, 1),
                staged.Receipt(7, TABLE_UUID, "s1", "c1", clock_b, 1),
            ]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        with pytest.raises(staged.StagingEvidenceHeld):
            sink.write(conversion.table, kafka_offsets=offsets)
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    def test_partial_lookup_matching_available_clock_replays_from_manifest(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)

        def both(keys):
            return [
                staged.Receipt(
                    7,
                    TABLE_UUID,
                    key.source_id,
                    key.copy_id,
                    clock_a if key.source_id == "s1" else clock_b,
                    1,
                )
                for key in keys
            ]

        first = staged.StagedSink(inner, receipt_lookup=both)
        assert first.write(conversion.table, kafka_offsets=offsets) == 2
        payload = catalog.commit_prepared.call_args.args[0]
        message = payload["message"]
        assert "staged_evidence=" in message
        assert "staged_evidence_manifest=" in message
        assert "s1" not in message and "s2" not in message
        key = payload["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=message)]

        def lookup(keys):
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock_a, 1) for key in keys if key.source_id == "s1"]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        assert sink.write(conversion.table, kafka_offsets=offsets) == 0
        assert sink.last_write_was_replay() is True
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    def test_partial_lookup_changed_clock_holds_against_manifest(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)
        entries = (
            (("7", TABLE_UUID, "s1", "c1"), 1, clock_a),
            (("7", TABLE_UUID, "s2", "c2"), 1, clock_b),
        )
        manifest = staged.staged_evidence_manifest(entries)
        digest = staged.staged_evidence_digest(entries)
        assert manifest is not None
        key = inner.staged_commit_key(TABLE_UUID, offsets, (("7", "s1", "c1"), ("7", "s2", "c2")))
        assert key is not None
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [
            SimpleNamespace(
                snapshot_id=7,
                message=f"staged_evidence={digest}\nstaged_evidence_manifest={manifest}",
            )
        ]

        def lookup(keys):
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock_b, 1) for key in keys if key.source_id == "s1"]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        with pytest.raises(staged.StagingEvidenceHeld):
            sink.write(conversion.table, kafka_offsets=offsets)
        table.prepare_append_tables.assert_not_called()
        catalog.commit_prepared.assert_not_called()

    @patch("millpond.hoglake.metrics")
    def test_prepared_partial_lookup_verifies_available_clocks(self, mock_metrics):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)

        def both(keys):
            return [
                staged.Receipt(
                    7,
                    TABLE_UUID,
                    key.source_id,
                    key.copy_id,
                    clock_a if key.source_id == "s1" else clock_b,
                    1,
                )
                for key in keys
            ]

        sink = staged.StagedSink(inner, receipt_lookup=both)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        assert inner._prepared is not None
        key = inner._prepared["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [
            SimpleNamespace(snapshot_id=7, message=f"staged_evidence={inner._prepared_evidence_digest}")
        ]

        def partial(keys):
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock_a, 1) for key in keys if key.source_id == "s1"]

        replay = staged.StagedSink(inner, receipt_lookup=partial)
        assert replay.write(conversion.table, kafka_offsets=offsets) == 2
        assert replay.last_write_was_replay() is True
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_prepared_partial_lookup_holds_changed_available_clock(self, mock_metrics):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)

        def both(keys):
            return [
                staged.Receipt(
                    7,
                    TABLE_UUID,
                    key.source_id,
                    key.copy_id,
                    clock_a if key.source_id == "s1" else clock_b,
                    1,
                )
                for key in keys
            ]

        sink = staged.StagedSink(inner, receipt_lookup=both)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        assert inner._prepared is not None
        key = inner._prepared["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}

        def partial_changed(keys):
            return [staged.Receipt(7, TABLE_UUID, "s1", "c1", clock_b, 1) for key in keys if key.source_id == "s1"]

        replay = staged.StagedSink(inner, receipt_lookup=partial_changed)
        with pytest.raises(staged.StagingEvidenceHeld):
            replay.write(conversion.table, kafka_offsets=offsets)
        assert inner._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    @patch("millpond.hoglake.metrics")
    def test_reused_key_partial_changed_clock_holds_offsets_after_snapshot_timeout(
        self, mock_hoglake_metrics, mock_main_metrics, mock_server, mock_time
    ):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)
        changed = datetime(2026, 3, 3, tzinfo=UTC)
        phase = {"value": "original"}

        def lookup(keys):
            if phase["value"] == "changed_partial":
                return [staged.Receipt(7, TABLE_UUID, "s1", "c1", changed, 1) for key in keys if key.source_id == "s1"]
            return [
                staged.Receipt(
                    7,
                    TABLE_UUID,
                    key.source_id,
                    key.copy_id,
                    clock_a if key.source_id == "s1" else clock_b,
                    1,
                )
                for key in keys
            ]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        receipt_available = {"value": False}
        published_key = {"value": None}

        def commit(*args, **kwargs):
            receipt_available["value"] = True
            published_key["value"] = args[0]["idempotency_key"]
            raise ValidationError(
                "validation",
                status_code=422,
                detail="idempotency_key reused with a different request",
            )

        def request(method, path, **kwargs):
            if not receipt_available["value"]:
                raise NotFoundError("no receipt", status_code=404)
            return {"operation_id": published_key["value"], "snapshot_id": 7, "schema_version": 1}

        catalog.commit_prepared.side_effect = commit
        client._request.side_effect = request
        catalog.snapshots.side_effect = httpx.ReadTimeout("snapshot timeout")
        kafka = MagicMock()
        with pytest.raises(staged.StagingEvidenceHeld, match="could not verify stored staged publication evidence"):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                2,
                {("events_json", 0): (0, 1)},
                1.0,
            )
        kafka.commit.assert_not_called()
        assert inner._prepared is not None
        assert inner._prepared_reused_key is not None
        key = inner._prepared["idempotency_key"]
        message = inner._prepared["message"]
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.side_effect = None
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=message)]
        phase["value"] = "changed_partial"
        with pytest.raises(staged.StagingEvidenceHeld, match="available staged receipt evidence does not match"):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                2,
                {("events_json", 0): (0, 1)},
                1.0,
            )
        kafka.commit.assert_not_called()
        assert inner._prepared is not None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        phase["value"] = "restored"
        main._flush(
            sink,
            _cfg(),
            kafka,
            conversion.table,
            100,
            2,
            {("events_json", 0): (0, 1)},
            1.0,
        )
        kafka.commit.assert_called_once()
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert _orphans(mock_hoglake_metrics) == [("already_published", 1)]
        mock_hoglake_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="already_published")

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_lookup_timeout_with_forbidden_receipt_probe_holds_offsets(self, mock_main_metrics, mock_server, mock_time):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        timed_out = {"value": True}

        def lookup(keys):
            if timed_out["value"]:
                raise TimeoutError("postgres lookup timed out")
            return [staged.Receipt(7, TABLE_UUID, key.source_id, key.copy_id, clock, 1) for key in keys]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        probe_phase = {"timeout": True}

        def request(method, path, **kwargs):
            if probe_phase["timeout"]:
                raise AssertionError("receipt probe must not run on lookup timeout")
            raise HoglakeError("forbidden", status_code=403, detail="forbidden")

        client._request.side_effect = request
        kafka = MagicMock()
        with pytest.raises(staged.StagingEvidenceHeld, match="receipt lookup timed out"):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                2,
                {("events_json", 0): (0, 1)},
                1.0,
            )
        kafka.commit.assert_not_called()
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 0
        assert catalog.commit_prepared.call_count == 0

        timed_out["value"] = False
        probe_phase["timeout"] = False
        main._flush(
            sink,
            _cfg(),
            kafka,
            conversion.table,
            100,
            2,
            {("events_json", 0): (0, 1)},
            1.0,
        )
        kafka.commit.assert_called_once()
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.hoglake.metrics")
    def test_reused_key_partial_lookup_matching_manifest_clears_losing_registration(self, mock_metrics):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        key = inner.staged_commit_key(TABLE_UUID, offsets, (("7", "s1", "c1"), ("7", "s2", "c2")))
        assert key is not None
        losing_a = datetime(2026, 3, 1, tzinfo=UTC)
        published_a = datetime(2026, 3, 3, tzinfo=UTC)
        shared_b = datetime(2026, 3, 2, tzinfo=UTC)
        published_entries = (
            ((7, TABLE_UUID, "s1", "c1"), 1, published_a),
            ((7, TABLE_UUID, "s2", "c2"), 1, shared_b),
        )
        manifest = staged.staged_evidence_manifest(published_entries)
        digest = staged.staged_evidence_digest(published_entries)
        assert manifest is not None
        message = f"staged_evidence={digest}\nstaged_evidence_manifest={manifest}"
        receipt_available = {"value": False}
        partial = {"value": False}

        def lookup(keys):
            if partial["value"]:
                return [
                    staged.Receipt(7, TABLE_UUID, "s1", "c1", published_a, 1) for key in keys if key.source_id == "s1"
                ]
            return [
                staged.Receipt(
                    7,
                    TABLE_UUID,
                    key.source_id,
                    key.copy_id,
                    losing_a if key.source_id == "s1" else shared_b,
                    1,
                )
                for key in keys
            ]

        def commit(*args, **kwargs):
            receipt_available["value"] = True
            raise ValidationError(
                "validation",
                status_code=422,
                detail="idempotency_key reused with a different request",
            )

        def request(method, path, **kwargs):
            if not receipt_available["value"]:
                raise NotFoundError("no receipt", status_code=404)
            return {"operation_id": key, "snapshot_id": 7, "schema_version": 1}

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        catalog.commit_prepared.side_effect = commit
        client._request.side_effect = request
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=message)]
        with pytest.raises(staged.StagingEvidenceHeld, match="does not match"):
            sink.write(conversion.table, kafka_offsets=offsets)
        assert inner._prepared is not None
        assert inner._prepared_reused_key == key
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        partial["value"] = True
        assert sink.write(conversion.table, kafka_offsets=offsets) == 0
        assert sink.last_write_was_replay() is True
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert _orphans(mock_metrics) == [("already_published", 1)]
        mock_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="already_published")

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_changed_clock_hold_then_lookup_timeout_keeps_offsets(self, mock_main_metrics, mock_server, mock_time):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)
        original = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [
                staged.Receipt(7, TABLE_UUID, key.source_id, key.copy_id, clock_a, 1) for key in keys
            ],
        )
        assert original.write(conversion.table, kafka_offsets=offsets) == 2
        key = catalog.commit_prepared.call_args.args[0]["idempotency_key"]
        message = catalog.commit_prepared.call_args.args[0]["message"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=message)]
        phase = {"value": "changed"}

        def lookup(keys):
            if phase["value"] == "timeout":
                raise TimeoutError("postgres lookup timed out")
            return [staged.Receipt(7, TABLE_UUID, key.source_id, key.copy_id, clock_b, 1) for key in keys]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        kafka = MagicMock()
        with pytest.raises(staged.StagingEvidenceHeld, match="does not match this receipt evidence"):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                2,
                {("events_json", 0): (0, 1)},
                1.0,
            )
        kafka.commit.assert_not_called()
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        phase["value"] = "timeout"
        with pytest.raises(staged.StagingEvidenceHeld, match="receipt lookup timed out"):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                2,
                {("events_json", 0): (0, 1)},
                1.0,
            )
        kafka.commit.assert_not_called()
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    @patch("millpond.hoglake.metrics")
    def test_lost_response_competing_clock_reconciles_through_flush(
        self, mock_hoglake_metrics, mock_main_metrics, mock_server, mock_time
    ):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)
        phase = {"clock": clock_a}

        def lookup(keys):
            return [staged.Receipt(7, TABLE_UUID, key.source_id, key.copy_id, phase["clock"], 1) for key in keys]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        with pytest.raises(httpx.ReadTimeout):
            sink.write(conversion.table, kafka_offsets=offsets)
        assert inner._prepared is not None
        key = inner._prepared["idempotency_key"]
        published_digest = staged.staged_evidence_digest(
            (
                ((7, TABLE_UUID, "s1", "c1"), 1, clock_b),
                ((7, TABLE_UUID, "s2", "c2"), 1, clock_b),
            )
        )
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=f"staged_evidence={published_digest}")]
        phase["clock"] = clock_b
        kafka = MagicMock()

        main._flush(
            sink,
            _cfg(),
            kafka,
            conversion.table,
            100,
            2,
            {("events_json", 0): (0, 1)},
            1.0,
        )

        kafka.commit.assert_called_once()
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1
        assert _orphans(mock_hoglake_metrics) == [("already_published", 1)]
        mock_hoglake_metrics.hoglake_commit_replays_total.labels.assert_called_once_with(outcome="already_published")

    @pytest.mark.parametrize(
        "receipt",
        [
            {"snapshot_id": 7, "schema_version": 1},
            {"operation_id": "other", "snapshot_id": 7, "schema_version": 1},
            {"operation_id": "staged-key", "snapshot_id": True, "schema_version": 1},
        ],
    )
    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_reused_key_malformed_receipt_holds_offsets(self, mock_main_metrics, mock_server, mock_time, receipt):
        from millpond import main

        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        key = inner.staged_commit_key(TABLE_UUID, offsets, (("7", "s1", "c1"), ("7", "s2", "c2")))
        assert key is not None
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        receipt_available = {"value": False}

        def commit(*args, **kwargs):
            receipt_available["value"] = True
            raise ValidationError(
                "validation",
                status_code=422,
                detail="idempotency_key reused with a different request",
            )

        def request(method, path, **kwargs):
            if not receipt_available["value"]:
                raise NotFoundError("no receipt", status_code=404)
            return receipt

        catalog.commit_prepared.side_effect = commit
        client._request.side_effect = request
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message="staged_evidence=retry-digest")]
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [
                staged.Receipt(7, TABLE_UUID, key.source_id, key.copy_id, clock, 1) for key in keys
            ],
        )
        kafka = MagicMock()

        with pytest.raises(staged.StagingEvidenceHeld, match="malformed commit receipt"):
            main._flush(
                sink,
                _cfg(),
                kafka,
                conversion.table,
                100,
                2,
                {("events_json", 0): (0, 1)},
                1.0,
            )

        kafka.commit.assert_not_called()
        assert inner._prepared is not None
        assert inner._prepared_reused_key == key
        assert catalog.snapshots.call_count == 0
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    def test_thousand_copy_partial_expiry_replays_from_manifest(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        messages = [
            (f'{{"uuid":"u{index}","event":"e","team_id":7,"source_id":"s{index}","copy_id":"c{index}"}}').encode()
            for index in range(1000)
        ]
        conversion = staged.convert(messages)
        assert conversion.table is not None
        offsets = (("events_json", 0, 0, 999),)
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        expired = {"value": False}

        def lookup(keys):
            return [
                staged.Receipt(7, TABLE_UUID, key.source_id, key.copy_id, clock, 1)
                for key in keys
                if not expired["value"] or key.source_id != "s0"
            ]

        sink = staged.StagedSink(inner, receipt_lookup=lookup)
        assert sink.write(conversion.table, kafka_offsets=offsets) == 1000
        payload = catalog.commit_prepared.call_args.args[0]
        message = payload["message"]
        assert "staged_evidence_manifest=" in message
        key = payload["idempotency_key"]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=message)]
        expired["value"] = True

        replay = staged.StagedSink(inner, receipt_lookup=lookup)
        assert replay.write(conversion.table, kafka_offsets=offsets) == 0
        assert replay.last_write_was_replay() is True
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

    def test_evidence_reads_reuse_validated_receipt_snapshot_id(self):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        key = "staged-key"
        clock = datetime(2026, 3, 1, tzinfo=UTC)
        batch = pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([clock], type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array([1], type=pa.int16()),
            }
        )
        entries = (((7, TABLE_UUID, "s1", "c1"), 1, clock),)
        digest = hoglake._staged_evidence_digest(batch)
        manifest = staged.staged_evidence_manifest(entries)
        assert manifest is not None
        message = f"staged_evidence={digest}\nstaged_evidence_manifest={manifest}"
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        catalog.snapshots.return_value = [SimpleNamespace(snapshot_id=7, message=message)]

        assert inner.reconcile_staged_receipt_with_evidence(key, batch, expected_table_uuid=TABLE_UUID) is True
        assert client._request.call_count == 1
        assert (
            inner.reconcile_staged_receipt_with_partial_evidence(key, entries, expected_table_uuid=TABLE_UUID) is True
        )
        assert client._request.call_count == 2

        offsets = (("events", 0, 0, 0),)
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("lost")]
        with pytest.raises(httpx.ReadTimeout):
            inner.write(
                batch,
                kafka_offsets=offsets,
                commit_key=key,
                staged_evidence_digest=digest,
                staged_evidence_entries=entries,
            )
        before = client._request.call_count
        assert inner.reconcile_prepared(offsets, commit_key=key, staged_evidence_digest=digest) == 1
        assert client._request.call_count == before + 1

    @patch("millpond.hoglake.metrics")
    def test_pre_send_connection_failure_rebuilds_staged_payload_for_corrected_evidence(self, mock_metrics):
        inner, client, catalog, ns, table = _sink(columns=self._columns())
        conversion = self._conversion()
        offsets = (("events_json", 0, 0, 1),)
        clock_a = datetime(2026, 3, 1, tzinfo=UTC)
        clock_b = datetime(2026, 3, 2, tzinfo=UTC)
        current_clock = {"value": clock_a}
        sink = staged.StagedSink(
            inner,
            receipt_lookup=lambda keys: [
                staged.Receipt(7, TABLE_UUID, key.source_id, key.copy_id, current_clock["value"], 1) for key in keys
            ],
        )
        catalog.commit_prepared.side_effect = [
            httpx.ConnectError("refused"),
            MagicMock(snapshot_id=7, schema_version=1),
        ]

        with pytest.raises(httpx.ConnectError):
            sink.write(conversion.table, kafka_offsets=offsets)
        assert inner._prepared is not None
        assert inner.prepared_may_have_been_submitted() is False
        key = inner._prepared["idempotency_key"]
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1

        current_clock["value"] = clock_b
        inner.reset_caches()
        assert sink.write(conversion.table, kafka_offsets=offsets) == 2
        assert inner._prepared is None
        assert table.prepare_append_tables.call_count == 2
        assert catalog.commit_prepared.call_count == 2
        assert [call.args[0]["idempotency_key"] for call in catalog.commit_prepared.call_args_list] == [
            key,
            key,
        ]


class TestStagedEvidenceDigest:
    _TYPES = {"inserted_at": pa.timestamp("us", tz="UTC"), "_source_inserted_at_version": pa.int16()}

    def _table(self, clocks, *, versions=(1, 1), keys=(("7", "s1", "c1"), ("7", "s2", "c2"))):
        return pa.table(
            {
                "team_id": pa.array([int(key[0]) for key in keys], type=pa.int64()),
                "source_id": pa.array([key[1] for key in keys], type=pa.string()),
                "copy_id": pa.array([key[2] for key in keys], type=pa.string()),
                "inserted_at": pa.array(clocks, type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array(list(versions), type=pa.int16()),
            }
        )

    def test_digest_uses_logical_rows_not_arrow_offsets_or_chunks(self):
        clock_a = datetime(2026, 1, 1, tzinfo=UTC)
        clock_b = datetime(2026, 1, 2, tzinfo=UTC)
        table = self._table([clock_a, clock_b])
        whole = hoglake._staged_evidence_digest(table)
        first = table.slice(0, 1)
        second = table.slice(1, 1)

        assert hoglake._staged_evidence_digest(first) != hoglake._staged_evidence_digest(second)
        assert hoglake._staged_evidence_digest(first) != whole
        assert hoglake._staged_evidence_digest(pa.concat_tables([first, second])) == whole
        chunked = pa.Table.from_batches(
            [first.to_batches()[0], second.to_batches()[0]],
            schema=table.schema,
        )
        assert chunked.column("inserted_at").num_chunks == 2
        assert hoglake._staged_evidence_digest(chunked) == whole
        reordered = self._table([clock_b, clock_a], keys=(("7", "s2", "c2"), ("7", "s1", "c1")))
        assert hoglake._staged_evidence_digest(reordered) == whole
        swapped = self._table([clock_b, clock_a])
        assert hoglake._staged_evidence_digest(swapped) != whole

    def test_digest_distinguishes_explicit_null_and_presence_version(self):
        table = self._table([None, datetime(2026, 1, 2, tzinfo=UTC)])
        changed_null = self._table([datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)])
        changed_version = self._table(
            [None, datetime(2026, 1, 2, tzinfo=UTC)],
            versions=(2, 1),
        )
        assert hoglake._staged_evidence_digest(table) != hoglake._staged_evidence_digest(changed_null)
        assert hoglake._staged_evidence_digest(table) != hoglake._staged_evidence_digest(changed_version)

    @patch("millpond.hoglake.metrics")
    def test_append_only_replay_requires_receipt_read_permission(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        batch = pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([datetime(2026, 1, 1, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array([1], type=pa.int16()),
            }
        )
        offsets = (("events", 0, 0, 0),)
        key = "staged-key"
        catalog.commit_prepared.side_effect = [httpx.ReadTimeout("response lost")]
        with pytest.raises(httpx.ReadTimeout):
            s.write(batch, kafka_offsets=offsets, commit_key=key)
        assert s._prepared is not None

        with patch("millpond.hoglake.HoglakeClient", return_value=client):
            fresh = hoglake.HoglakeSink(_cfg())
        fresh.require_columns(self._TYPES)
        catalog.commit_prepared.side_effect = [
            ValidationError(
                "validation",
                status_code=422,
                detail="idempotency_key reused with a different request",
            )
        ]
        client._request.side_effect = HoglakeError("forbidden", status_code=403, detail="forbidden")
        file_requests = []

        def table_request(method, path, **kwargs):
            if path.endswith("/files"):
                file_requests.append(path)
                raise AssertionError("append-only recovery must not list table files")
            return {"table_uuid": TABLE_UUID}

        ns._catalog._client._request.side_effect = table_request
        with pytest.raises(hoglake.HoglakeSinkError, match="commit-receipt") as held:
            fresh.write(batch, kafka_offsets=offsets, commit_key=key)
        assert held.value.staged_evidence_changed is True
        assert file_requests == []
        assert catalog.commit_prepared.call_count == 2
        assert table.prepare_append_tables.call_count == 2

    @patch("millpond.hoglake.metrics")
    def test_staged_reused_key_evidence_timeout_retains_prepared_registration(self, mock_metrics):
        columns = [
            *_EVENTS_COLUMNS,
            _col("inserted_at", "timestamptz", 6, 6),
            _col("_source_inserted_at_version", "int16", 7, 7),
        ]
        s, client, catalog, ns, table = _sink(columns=columns)
        s.require_columns(self._TYPES)
        batch = pa.table(
            {
                "uuid": ["a"],
                "inserted_at": pa.array([datetime(2026, 1, 1, tzinfo=UTC)], type=pa.timestamp("us", tz="UTC")),
                "_source_inserted_at_version": pa.array([1], type=pa.int16()),
            }
        )
        offsets = (("events", 0, 0, 0),)
        key = "staged-key"
        reused = ValidationError(
            "validation",
            status_code=422,
            detail="idempotency_key reused with a different request",
        )
        catalog.commit_prepared.side_effect = [reused, reused]
        client._request.side_effect = None
        client._request.return_value = {"operation_id": key, "snapshot_id": 7, "schema_version": 1}
        snapshot_calls = {"count": 0}

        def snapshots(*args, **kwargs):
            snapshot_calls["count"] += 1
            if snapshot_calls["count"] == 1:
                raise httpx.ReadTimeout("snapshot timeout")
            return [
                MagicMock(
                    snapshot_id=7,
                    message=f"staged_evidence={s._prepared_evidence_digest}",
                )
            ]

        catalog.snapshots.side_effect = snapshots
        with pytest.raises(
            hoglake.HoglakeSinkError, match="could not verify stored staged publication evidence"
        ) as held:
            s.write(batch, kafka_offsets=offsets, commit_key=key)
        assert held.value.staged_evidence_changed is True
        assert s._prepared is not None
        assert table.prepare_append_tables.call_count == 1

        assert s.write(batch, kafka_offsets=offsets, commit_key=key) == 0
        assert s._prepared is None
        assert table.prepare_append_tables.call_count == 1
        assert catalog.commit_prepared.call_count == 1


class TestClientCredentialsAuth:
    """The client-credentials grant against the issuer's token endpoint:
    15-minute tokens refreshed before they expire, one retry on a 401,
    and `slow_down` / Retry-After waited out rather than raised."""

    class _Clock:
        def __init__(self) -> None:
            self.now = 1000.0
            self.slept: list[float] = []

        def __call__(self) -> float:
            return self.now

        def sleep(self, seconds: float) -> None:
            self.slept.append(seconds)
            self.now += seconds

    class _Issuer:
        """Stands in for the `httpx` module/client `post` the mint calls."""

        def __init__(self, clock, answers) -> None:
            self.clock = clock
            self.answers = list(answers)
            self.calls: list[dict] = []

        def post(self, url, *, auth, data, headers, timeout):
            self.calls.append({"url": url, "auth": auth, "data": data})
            answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
            if isinstance(answer, Exception):
                raise answer
            latency, response = answer if isinstance(answer, tuple) else (0.0, answer)
            self.clock.now += latency
            return response

    @staticmethod
    def _token(value: str = "tok-1", expires_in: int = 900) -> httpx.Response:
        return httpx.Response(200, json={"access_token": value, "token_type": "Bearer", "expires_in": expires_in})

    @staticmethod
    def _slow_down(retry_after: str | None = "3", status: int = 429) -> httpx.Response:
        headers = {"Retry-After": retry_after} if retry_after is not None else {}
        return httpx.Response(
            status, json={"error": "slow_down", "error_description": "too many token requests"}, headers=headers
        )

    def _auth(self, answers):
        clock = self._Clock()
        issuer = self._Issuer(clock, answers)
        auth = hoglake.ClientCredentialsAuth(
            "http://issuer.local/oauth/token", "client_abc", "s3cret", http=issuer, clock=clock, sleep=clock.sleep
        )
        return auth, issuer, clock

    @staticmethod
    def _send(auth, status: int = 200) -> list[str]:
        """Drive one request through the flow, answering every send with
        `status`; the Authorization header of each send, in order (read
        as sent: the flow re-sends the same request object)."""
        request = httpx.Request("POST", "http://localhost:28080/v1/catalogs/posthog/commit/prepared")
        flow = auth.auth_flow(request)
        sent = next(flow)
        headers = [sent.headers["Authorization"]]
        try:
            while True:
                sent = flow.send(httpx.Response(status, request=sent))
                headers.append(sent.headers["Authorization"])
        except StopIteration:
            return headers

    def test_the_grant_is_client_credentials_for_the_hoglake_audience(self):
        auth, issuer, _clock = self._auth([self._token()])
        self._send(auth)
        (call,) = issuer.calls
        assert call["data"] == {"grant_type": "client_credentials", "audience": "hoglake"}
        assert call["auth"] == ("client_abc", "s3cret")

    def test_one_token_is_reused_until_shortly_before_it_expires(self):
        auth, issuer, clock = self._auth([self._token("tok-1"), self._token("tok-2")])
        assert self._send(auth)[0] == "Bearer tok-1"
        clock.now += 839  # 900 s token, refreshed 60 s early
        assert self._send(auth)[0] == "Bearer tok-1"
        assert len(issuer.calls) == 1
        clock.now += 1
        assert self._send(auth)[0] == "Bearer tok-2"
        assert len(issuer.calls) == 2

    def test_the_lifetime_is_counted_from_when_the_mint_was_sent(self):
        # A 20 s answer must not stretch the token past its `exp`.
        auth, issuer, clock = self._auth([(20.0, self._token("tok-1")), self._token("tok-2")])
        self._send(auth)
        clock.now += 820  # 840 s after the mint was SENT
        assert self._send(auth)[0] == "Bearer tok-2"

    def test_a_short_lived_token_refreshes_at_four_fifths(self):
        # A credential near its `expires_at` gets a shorter token.
        auth, issuer, clock = self._auth([self._token("tok-1", expires_in=100), self._token("tok-2")])
        self._send(auth)
        clock.now += 80
        assert self._send(auth)[0] == "Bearer tok-2"

    def test_a_401_remints_once_and_retries_once(self):
        auth, issuer, _clock = self._auth([self._token("tok-1"), self._token("tok-2")])
        assert self._send(auth, status=401) == ["Bearer tok-1", "Bearer tok-2"]
        assert len(issuer.calls) == 2

    def test_slow_down_is_waited_out_for_its_retry_after(self):
        auth, issuer, clock = self._auth([self._slow_down("3"), self._token("tok-1")])
        assert self._send(auth)[0] == "Bearer tok-1"
        (slept,) = clock.slept
        assert 3.0 <= slept <= 3.0 * (1 + hoglake._MINT_JITTER)

    def test_slow_down_as_rfc8628_spells_it_is_waited_out_too(self):
        auth, issuer, clock = self._auth([self._slow_down("2", status=400), self._token()])
        self._send(auth)
        assert len(clock.slept) == 1 and clock.slept[0] >= 2.0

    def test_an_unavailable_issuer_is_waited_out(self):
        unavailable = httpx.Response(503, json={"error": "temporarily_unavailable"}, headers={"Retry-After": "5"})
        auth, issuer, clock = self._auth([unavailable, self._token()])
        self._send(auth)
        assert clock.slept[0] >= 5.0

    def test_without_retry_after_the_wait_doubles(self):
        auth, issuer, clock = self._auth([self._slow_down(None), self._slow_down(None), self._token()])
        self._send(auth)
        assert [round(s) for s in clock.slept] in ([1, 2], [1, 3], [2, 2], [2, 3])  # 1, 2 plus upward jitter
        assert 1.0 <= clock.slept[0] <= 1.25 and 2.0 <= clock.slept[1] <= 2.5

    def test_the_waits_are_bounded_and_the_refusal_then_raised_as_retryable(self):
        auth, issuer, clock = self._auth([self._slow_down("30")])
        with pytest.raises(HoglakeError) as refused:
            self._send(auth)
        assert refused.value.status_code == 429
        assert sum(clock.slept) <= hoglake._MINT_BUDGET_S
        assert len(issuer.calls) <= hoglake._MINT_ATTEMPTS
        # The write loop's ladder takes over from here.
        assert hoglake.is_retryable(refused.value)

    def test_a_hostile_retry_after_is_capped(self):
        auth, issuer, clock = self._auth([self._slow_down("86400"), self._token()])
        self._send(auth)
        assert clock.slept[0] <= hoglake._MINT_WAIT_MAX_S * (1 + hoglake._MINT_JITTER)

    def test_each_request_is_charged_to_the_budget(self, monkeypatch):
        # The last request admitted gets what is left of the budget as its
        # timeout, not a fresh `_MINT_TIMEOUT_S`, so the whole mint ends
        # inside `_MINT_BUDGET_S` even when its requests are slow.
        monkeypatch.setattr(hoglake.random, "uniform", lambda a, b: 0.0)
        auth, issuer, clock = self._auth(
            [(0.0, self._slow_down("25")), (20.0, self._slow_down("8")), (7.0, self._slow_down("1"))]
        )
        timeouts: list[float] = []
        post = issuer.post

        def recording_post(url, *, auth, data, headers, timeout):
            timeouts.append(timeout)
            return post(url, auth=auth, data=data, headers=headers, timeout=timeout)

        issuer.post = recording_post
        started = clock.now
        with pytest.raises(HoglakeError) as refused:
            self._send(auth)
        # t=0 request, wait 25; t=25 request (20 s), wait 8; t=53: 7 s left.
        assert timeouts == [hoglake._MINT_TIMEOUT_S, hoglake._MINT_TIMEOUT_S, 7.0]
        assert clock.now - started <= hoglake._MINT_BUDGET_S
        assert hoglake.is_retryable(refused.value)

    def test_no_request_is_started_without_time_to_finish(self, monkeypatch):
        monkeypatch.setattr(hoglake.random, "uniform", lambda a, b: 0.0)
        auth, issuer, clock = self._auth([(0.0, self._slow_down("30")), (29.5, self._slow_down("0"))])
        started = clock.now
        with pytest.raises(HoglakeError):
            self._send(auth)
        # 59.5 s spent: a third request would have half a second, so none.
        assert len(issuer.calls) == 2
        assert clock.now - started <= hoglake._MINT_BUDGET_S

    def test_the_flush_reserves_a_mint_when_the_token_falls_due(self):
        auth, issuer, clock = self._auth([self._token("tok-1", expires_in=900)])
        # Nothing minted yet: the next attempt mints, under its whole budget.
        assert auth.mint_reserve_s(100.0) == hoglake._MINT_BUDGET_S
        self._send(auth)
        # Fresh (refresh due at +840 s): only a 401's re-mint can happen.
        assert auth.mint_reserve_s(100.0) == hoglake._MINT_TIMEOUT_S
        clock.now += 800
        assert auth.mint_reserve_s(100.0) == hoglake._MINT_BUDGET_S

    def test_the_sink_adds_the_mint_reserve_to_each_attempt(self):
        plain, *_ = _sink()
        budget, attempt = plain.write_flush_deadline()
        cfg = _cfg(
            hoglake_auth_token_url="http://issuer.local/oauth/token",
            hoglake_auth_client_id="client_abc",
            hoglake_auth_client_secret="s3cret",
            hoglake_auth_source="client_credentials",
        )
        minting, *_ = _sink(cfg)
        assert isinstance(minting._auth, hoglake.ClientCredentialsAuth)
        assert minting.write_flush_deadline() == (budget, attempt + hoglake._MINT_BUDGET_S)

    def test_invalid_client_is_raised_at_once_and_is_permanent(self):
        refused = httpx.Response(
            401, json={"error": "invalid_client", "error_description": "client authentication failed"}
        )
        auth, issuer, clock = self._auth([refused])
        with pytest.raises(HoglakeError, match="invalid_client") as error:
            self._send(auth)
        assert clock.slept == []
        assert len(issuer.calls) == 1
        assert not hoglake.is_retryable(error.value)

    def test_an_unreachable_issuer_is_retried_then_raised_without_a_status(self):
        down = httpx.ConnectError("refused")
        auth, issuer, clock = self._auth([down, self._token()])
        self._send(auth)
        assert len(clock.slept) == 1

    def test_an_answer_without_a_usable_token_is_refused(self):
        auth, issuer, clock = self._auth([httpx.Response(200, json={"access_token": "", "expires_in": 900})])
        with pytest.raises(HoglakeError, match="no usable token"):
            self._send(auth)

    def test_make_catalog_auth_builds_it_from_the_trio(self):
        auth = hoglake.make_catalog_auth(
            _cfg(
                hoglake_auth_token_url="http://issuer.local/oauth/token",
                hoglake_auth_client_id="client_abc",
                hoglake_auth_client_secret="s3cret",
            )
        )
        assert isinstance(auth, hoglake.ClientCredentialsAuth)
        assert auth._audience == "hoglake"

    def test_no_credential_means_no_auth_object_at_all(self):
        assert hoglake.make_catalog_auth(_cfg()) is None


class TestStagedCommitKeyCompatibility:
    @staticmethod
    def _legacy_key(catalog, namespace, table, table_uuid, kafka_offsets, identities, stream_identity=None):
        normalized_offsets = []
        for item in kafka_offsets:
            to_wire = getattr(item, "to_wire", None)
            if callable(to_wire):
                item = to_wire()
            topic, partition, first, last = item
            normalized_offsets.append((str(topic), int(partition), int(first), int(last)))
        normalized_identities = [
            [part if isinstance(part, (str, int)) and not isinstance(part, bool) else str(part) for part in item]
            for item in identities
        ]
        normalized_identities.sort(
            key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        )
        payload = {
            "version": hoglake.STAGED_COMMIT_KEY_VERSION,
            "catalog": catalog,
            "namespace": namespace,
            "table": table,
            "table_uuid": table_uuid,
            "kafka_offsets": [list(item) for item in sorted(normalized_offsets)],
            "identities": normalized_identities,
        }
        if stream_identity is not None:
            payload["stream_identity"] = stream_identity
        name = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return str(uuid.uuid5(hoglake._IDEMPOTENCY_NAMESPACE, name))

    def test_staged_key_without_stream_identity_matches_base_v2_encoding(self):
        payload = {
            "version": hoglake.STAGED_COMMIT_KEY_VERSION,
            "catalog": "cat",
            "namespace": "ns",
            "table": "tbl",
            "table_uuid": "0e0b6c8e-0000-0000-0000-000000000001",
            "kafka_offsets": [["topic", 0, 0, 1]],
            "identities": [["7", "s1", "c1"]],
        }
        expected = str(
            uuid.uuid5(
                hoglake._IDEMPOTENCY_NAMESPACE,
                json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True),
            )
        )
        assert (
            hoglake.derive_staged_commit_key(
                catalog="cat",
                namespace="ns",
                table="tbl",
                table_uuid="0e0b6c8e-0000-0000-0000-000000000001",
                kafka_offsets=[("topic", 0, 0, 1)],
                identities=[["7", "s1", "c1"]],
                stream_identity=None,
            )
            == expected
        )

    def test_staged_key_preserves_legacy_encoding_with_stream_and_escapes(self):
        identities = [
            ["7", 's\x00\t\n"\\\x1f', "c1"],
            ["7", "sé€😀", "c2"],
            ["7", "s", "01"],
            ["7", "s", "1"],
            [7, "s", "c3"],
            [8, "s", "c4"],
            ["7", "s", "c5", 100],
            ["7", "s", "c5", 1],
        ]
        offsets = [("topic\x00é", 0, 0, 9), ("topic", 1, 10, 100)]
        for stream_identity in (None, "stream\x00é😀"):
            kwargs = dict(
                catalog="cat",
                namespace="ns",
                table="tbl",
                table_uuid="0e0b6c8e-0000-0000-0000-000000000001",
                kafka_offsets=offsets,
                identities=identities,
                stream_identity=stream_identity,
            )
            assert hoglake.derive_staged_commit_key(**kwargs) == self._legacy_key(**kwargs)

    def test_staged_key_large_escape_heavy_identities_are_bounded_and_compatible(self):
        identities = [["7", f"s{i}", ('\x00\x01\t\n"\\' * 512) + f"é😀{i}"] for i in range(512)]
        kwargs = dict(
            catalog="cat",
            namespace="ns",
            table="tbl",
            table_uuid="0e0b6c8e-0000-0000-0000-000000000001",
            kafka_offsets=[("topic", 0, 0, 511)],
            identities=identities,
            stream_identity="stream-1",
        )
        expected = self._legacy_key(**kwargs)
        import tracemalloc

        tracemalloc.start()
        actual = hoglake.derive_staged_commit_key(**kwargs)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert actual == expected
        assert peak < 16 * 1024 * 1024
