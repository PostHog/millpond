# Millpond — Kafka to DuckLake

A standalone Python app that consumes from a Kafka topic and writes to a [DuckLake](https://github.com/duckdb/ducklake) table. Single thread, single loop, no Kafka Connect. One deployment writes to exactly one table.

**Contents:**
[Naming](#naming) | [Why](#why) | [Architecture](#architecture) | [Destination](#destination) | [Record Handling](#record-handling) | [Adaptive Backpressure](#adaptive-backpressure) | [Performance](#performance) | [Resource Footprint](#resource-footprint) | [Setup](#setup) | [Development](#development) | [Configuration](#configuration) | [Releases](#releases) | [Deployment](#deployment) | [Partitioning](#partitioning) | [Object Sizing](#object-sizing) | [Error Handling](#error-handling-and-retries) | [Multiple Pipelines](#multiple-pipelines) | [AWS Credential Isolation](#aws-credential-isolation) | [Operational Notes](#operational-notes) | [tools](tools/README.md)

## Naming

<img src="imgs/500px-Hagley_mill_race.jpeg" alt="A mill pond" width="300" align="right">

> **millpond** (noun): a pond created by damming a stream to produce a head of water for operating a mill.
> — [Merriam-Webster](https://www.merriam-webster.com/dictionary/millpond)

Millpond accumulates a stream of Kafka records until a threshold is reached, then releases them into a downstream lake. Like a [mill pond](https://en.wikipedia.org/wiki/Mill_pond) feeding a lake.

## Why

Kafka Connect imposes ~1100 lines of lock management, scheduled executors, and rebalance handling to work around its lack of backpressure and explicit offset control. Millpond replaces all of that with:

```
loop:
  consume() → JSON → Arrow → accumulate
  when buffer full or time elapsed:
    write to lake → commit offsets
```

Single thread, single loop. Kafka is the buffer. Offset commit is explicit (after successful write only). No data loss window.

## Architecture

```
K8s StatefulSet (N replicas)
  └─ Pod (ordinal 0..N-1)
       └─ Single loop: consume → convert → [coerce] → [filter] → accumulate → [sort] → flush → commit
```

- One topic and one table per deployment
- Static partition assignment via pod ordinal — no consumer groups
- If a pod dies, its partitions stop being consumed until K8s restarts it
- Optional coercion, filter, and sort stages — see [Record Handling](#record-handling) below
- The hot path is one thread; auxiliary threads only: an HTTP server on `:8000` (`/metrics`, `/healthz`, `/readyz`), librdkafka's stats callback, and the optional include-values poller

## Destination

Millpond writes to one of two destinations, selected by `MILLPOND_DESTINATION` (default `ducklake`). A single deployment writes to exactly one table — there is no per-batch routing, and a pod's destination is fixed for its lifetime.

|  | DuckLake | Hoglake |
|---|---|---|
| Catalog | Postgres (via DuckDB ducklake extension) | The hoglake control plane (REST service over Postgres; clients never touch its database) |
| Storage | S3 / S3-compatible | S3 / S3-compatible — millpond writes the parquet itself via pyhoglake and registers it in a footer-shipping commit; the server never opens data files. Each partition group is encoded from Arrow straight to a buffer and uploaded as a single `PutObject` (boto3, objects ≤ 8 MiB), 64 in flight; no temp files, and a 271-file flush is ~5 waves of round trips rather than 271 serial three-request multipart uploads |
| Reader ecosystem | DuckDB-native; growing third-party support | hoglake duckdb-client, Trino connector, changefeed consumers (hedgerow) |
| Partitioning | Caller-supplied via `DUCKLAKE_PARTITION_BY`; arbitrary DDL expression | `HOGLAKE_PARTITION_BY` mapped onto Iceberg-semantics transforms (`identity`, `year`, `month`, `day`, `hour`, `bucket(col, N)`) at table creation, verified afterwards, and reconciled against the live table on every resolve; one parquet file per partition tuple per flush, all in one atomic commit |
| Sort order | Not declared (batches pre-sorted via `MILLPOND_SORT_BY`) | `MILLPOND_SORT_BY` additionally declared as the table's sort order at creation (advisory for writers, binding for hoglake compaction), and reconciled like the partition spec |
| Schema evolution | DuckDB DDL (`ADD COLUMN IF NOT EXISTS`, `ALTER COLUMN SET DATA TYPE` with widening enforcement) | Typed alter ops (`add_column`; `promote_column` for `int→long`, `float→double`); same per-column degrade-and-metric posture |
| VARIANT | Dual-write companions (`MILLPOND_VARIANT_COLUMNS`: `properties` → `properties_variant` beside the string) | Live `variant` columns of a **pre-created** table are written directly from the same-named source field, in the column's declared shredded layout (pyhoglake ≥ 1.4.8). No companion, no knob for which columns; `MILLPOND_VARIANT_COLUMNS` is rejected at startup. See [VARIANT columns](#variant-columns) |
| Maintenance tooling | Bundled (`tools/ducklake_maintenance.py` CronJob CLI, `tools/ducklake_metrics.py` exporter — daemon or one-shot push) | Server-side (hoglake expiry/cleanup/compaction loops) — nothing bundled here |
| `_inserted_at` column | Added at INSERT via DuckDB `NOW()` (per-row, microsecond drift possible within a flush) | Stamped Arrow-side, one timestamptz value per flush (every row in a flush shares it) |
| Multi-pod concurrent writes | Native; idempotent DDL handles races | Native; appends never conflict with appends. Each commit carries the `read_snapshot` its files were built against, so DDL landing in between is refused as `ddl_since_read_snapshot` — not a wrong file — and the flush rebuilds against a fresh read; the incarnation guard (`expected_table_uuid`) refuses cross-incarnation appends atomically |
| Startup validation | Connects in the sink constructor | Resolves the catalog in the sink constructor, so a bad URL, bad credentials or a missing catalog fails before the pod claims readiness |
| Commit retries | `DUCKLAKE_MAX_RETRY_COUNT` (inner loop, default 100, a flat 250 ms apart) under millpond's 3 outer attempts | `HOGLAKE_MAX_RETRY_COUNT` outer attempts (default 6; there is no inner loop), honoring the server's `Retry-After` on 503 backpressure as a floor under the exponential curve |

Both sinks (`millpond/ducklake.py`, `millpond/hoglake.py`) implement the `Sink` protocol (`millpond/sink.py`) and expose three methods to `main.py`: `write(batch) -> int`, `reset_caches()`, `close()`. `make_sink(cfg)` dispatches on the destination with lazy backend imports.

Both destinations are at-least-once at the pipeline level: Kafka offsets commit only after a successful write, so a pod that dies between the write and the offset commit replays its last batch on restart.

The hoglake path is stronger than that *within a process*, and it has to be. The catalog is reached over HTTP, so a commit the server applied whose response is lost looks exactly like a commit that never happened, and hoglake deliberately permits the same data-file path to be registered twice — a naive retry publishes the rows again. So each flush is published under an idempotency key naming the destination table incarnation and the complete Kafka offset range it covers, and the uploaded registration is held in memory across retries. The retry is then byte-identically the same request, and the server answers it from its receipt without writing.

**What it does not buy is exactly-once across a restart.** Nothing is held across a process boundary: the rebuilt flush stamps a fresh `_inserted_at` and uploads under fresh object names, so the replayed request is never byte-identical. All the key can do there is recognize a repeated *boundary* and decline to publish over it twice — and the boundary is not reproducible in general, because it is wherever the size and time triggers happened to cut (the size trigger accumulates per poll batch, the time trigger is wall-clock, the allowlist is mutable, and every partition in the flush has to coincide). Across process boundaries this pipeline is at-least-once, with the duplicate opportunistically suppressed when the boundary does repeat.

| Failure | Result |
|---|---|
| Commit response lost (timeout, reset, 502) | Retry replays the identical request; the rows publish **exactly once** (`millpond_hoglake_commit_replays_total{outcome="replayed"}`). |
| Pod dies after the commit applied, before the offsets committed, and the rebuilt flush cuts at the *same* boundary | Recognized by its key and accepted without republishing (`…{outcome="already_published"}`); the flush reports **zero** rows written, because this process published none. The rebuilt upload is orphaned — see below. |
| …and the rebuilt flush cuts at a *different* boundary | A different publication by every name anyone has: **the rows land twice**. At-least-once, as above. |
| Commit refused (409 conflict, 422 validation) | Zero rows registered, atomically. The prepared payload is dropped (the server has judged it; an identical resend gets the identical answer) and the uploaded parquet is orphaned. |
| Destination altered since the flush's `read_snapshot` (another pod's `add_column`, a re-spec) | Refused as 409 `ddl_since_read_snapshot` — atomically, zero rows. The payload is dropped (its basis is frozen, so replaying is a livelock), the sink's cached table shape is dropped, and the flush rebuilds against a fresh read. Retryable through `_write_with_retry`; the refused flush's parquet is orphaned. |
| The flush's `read_snapshot` fell below the catalog's expiry floor before the commit | Refused 410. Same recovery: the server cannot evaluate a conflict window it no longer retains, the floor only moves forward, so the payload is dropped and the flush rebuilds at a retained snapshot. |
| Pod dies before the commit is sent | Nothing published; Kafka replays. The upload, if it happened, is orphaned. |
| Table dropped and recreated under the same name | Refused, never published. `_prepare` pins `expected_table_uuid` to the incarnation the sink resolved *and reconciled*, so a recreation is caught either by pyhoglake's pre-flight re-resolve (on a cold writer cache — no upload spent) or by the server's own guard at the commit, as 409 `table_recreated` (on a warm one — that flush's upload is orphaned, which is the price of making the steady-state flush read nothing). Retryable either way: the flush re-resolves, reconciles the recreated table against config, and rebuilds against it — under a key that names the live incarnation, so the new table can never answer from its predecessor's receipt. One case is *not* a refusal and should not be: a commit that applied to the old incarnation and whose response was lost is answered from its **receipt** on replay, before the server resolves any table, so the sink accepts it even though the name now resolves to the new table. Those rows were published — into the table that existed when the commit landed; the drop destroyed them afterwards, which is what a drop does. Re-publishing them into the new incarnation would publish the same flush twice. |

**Orphaned objects are a real, unreclaimed cost.** Hoglake's `cleanup` reclaims only files the *server* queued for removal (snapshot expiry, table drop, compaction staging); files a client uploaded are not in that set, and automated cleanup for them is explicitly future work on the hoglake side. Every parquet millpond uploads without registering is therefore billed storage until somebody deletes it. `millpond_hoglake_orphaned_files_total` counts them, and the warning that accompanies every increment names the **full object URI of each one** (capped per line, with a count of any it left out). The counter carries a `reason` label — one fixed value per abandonment site: `prepare_failed`, `commit_refused`, `ddl_since_read_snapshot`, `table_recreated`, `read_snapshot_expired`, `already_published`, `superseded`, `shutdown` — so a routine shutdown orphan and a re-spec quietly refusing every flush are different series rather than the same number. Summing over `reason` gives the total.

> **Delete those URIs, never the `…/{idempotency_key}/` prefix they share.** Object names under that prefix are `{uuid4}-{index}.parquet`, so a retry under the *same* key uploads fresh names beside the old ones. Sweeping the prefix after a later attempt succeeded deletes live, committed files. (An earlier revision of this document, and of the log line itself, advised exactly that sweep. It was wrong.)

The counter is **exact**, on every path. Where a prepared payload exists the files are known to be in object storage and known to number `len(files)`: a commit the server refuses, a rebuilt flush the receipt declines, a payload superseded by the next flush, and a payload still unpublished at `close()`. A flush that fails *inside* `prepare` used to be the gap — millpond had no way to know how far the upload loop got, so it counted nothing and logged an invented upper bound. pyhoglake ≥ 1.1.1 closes it: every exception leaving `prepare_append_tables` carries `uploaded_files` (uploads that completed without error) and `uploaded_uris` (their URIs), and a refusal raised before the first upload carries `0` / `()`. millpond reads those rather than reasoning about where in someone else's loop a given failure fires — a deduction that was wrong twice on this branch, and one the concurrent fan-out now makes impossible in principle: uploads run 64 at a time, so the URIs are *not* a contiguous prefix of the groups (group 7 can land while group 6 fails) and nothing about a file can be inferred from a position or a count. Only the URIs are meaningful. Retries do not inflate anything: a held payload is re-sent, not re-uploaded.

Two caveats remain, both pushing the same way — the counter can *undercount*, and still never invents an object:

- **The file a `prepare` failed on is in neither number.** Its request may never have been accepted, or a multipart close may have failed over a *truncated* object that really is in storage. The count is therefore a lower bound on objects present, and that one file has to be treated as possibly-there. The warning says so.
- **The stamp is best effort at the source.** An older pyhoglake does not set the attributes at all, and pyhoglake suppresses the `AttributeError` from an exception type whose `__slots__` refuse them. millpond reads with a `getattr` default of `0`, so either case books nothing rather than raising a second error over a live object-store failure.

And, as before, nothing can count the orphan a `SIGKILL` leaves between the upload and the commit.

## Record Handling

Several optional stages sit between Kafka conversion and the sink, applied in this order: column type coercion → allowlist filter → denylist filter → pending buffer → pre-write sort. Each is disabled when its env vars are unset.

### Allowlist filter

Drops records whose value in a configured field is not in a configured allowlist. Applied after JSON→Arrow conversion (and type coercion), before records enter the pending buffer.

```
MILLPOND_FILTER_KEEP_FIELD_NAME=team_id
MILLPOND_FILTER_VALUES=2,4,1956,69
```

Values auto-detect: tokens that all parse as integers become an int allowlist; otherwise the whole list is treated as strings.

Three skip reasons are tracked on `millpond_records_skipped_total`:

- `filter_field_missing` — column absent from this batch's schema, null for that row, or column type is not filterable (only integer, string and `uuid`-pinned columns are supported; bool, float, timestamp, struct, list, etc. are rejected explicitly to avoid silent surprising matches under PyArrow's `safe=True` cast semantics).
- `filter_excluded` — column present and non-null but value not in the allowlist. Expected steady-state drop reason.
- `filter_value_invalid` — the column is `uuid`-pinned and **no** configured value parses as a UUID, so nothing can be admitted. Its own label rather than `filter_field_missing`, which is a statement about the batch's schema: a bad include set and a renamed column need different fixes and must not share a series. Individual unparseable values do not land here — they are dropped from the comparison and counted on `millpond_errors_total{type="filter_value_invalid"}` while the rest of the set still applies.

Kept rows are also counted per matched value on `millpond_filter_matched_total{value=…}` (cardinality bounded by the include set).

### Denylist filter

Drops records whose value in `MILLPOND_FILTER_DROP_FIELD_NAME` is in `MILLPOND_FILTER_DROP_VALUES` — its own values var, never shared with the keep list. Runs after the keep-filter, so the composed semantics are keep ∩ ¬drop (e.g. a CP-driven include set minus an operator blacklist muting one tenant during an incident). Dropped rows count as `records_skipped_total{reason="filter_dropped"}`.

Failure semantics are deliberately the opposite of the keep-filter's: an allowlist that can't evaluate fails **closed** (drops the batch), a denylist that can't evaluate fails **open** — a missing field, unsupported column type, or incompatible value cast keeps the batch unchanged with a warning, so a schema hiccup can't turn the blacklist into data loss. Null field values are kept (a null can't match the blacklist).

### Dynamic allowlist source

The allowlist can be sourced at runtime from an HTTP endpoint instead of being fixed at startup: `MILLPOND_INCLUDE_VALUES_URL` names a URL returning a JSON array of scalars (ints or strings, matching the static list's type), polled on a background thread (default every 60s, ±10% jitter). Millpond knows nothing about the endpoint's meaning — the URL and an optional auth header (`MILLPOND_INCLUDE_VALUES_AUTH_HEADER_NAME` + `_AUTH_TOKEN`) are plain config.

How the static list and the polled set interact:

| `MILLPOND_FILTER_VALUES` (static) | `MILLPOND_INCLUDE_VALUES_URL` | `MILLPOND_INCLUDE_VALUES_MODE` | Effective allowlist | Endpoint's role |
|---|---|---|---|---|
| set | unset | unset | the static list | none — today's behavior, unchanged |
| set | set | `shadow` (default) | the static list | observability only: polled each interval, exports diff-vs-static gauges and staleness; its values are never applied |
| set | set | `authoritative` | the polled set **∪ the static list** | live: the endpoint governs everything it serves; the static list is a permanent manual floor ("pins") — values the endpoint has never heard of (legacy/grandfathered) stay included and can only be removed by a config deploy. Startup **blocks** until the first successful poll (no proceed-on-stale-bootstrap) |
| unset | unset | unset | no filter — all records kept | — |
| unset | set | any | **startup error** | the URL requires an active keep-filter, which requires static values |
| any | unset | set (or auth vars set) | **startup error** | MODE/auth without a URL means a dynamic source was intended; refusing beats silently running static-only |

In `authoritative` mode the polled set changes under safety rules shaped by a consequence asymmetry — an erroneous addition writes surplus rows, an erroneous removal silently drops records with no recovery:

- **Additions** apply on the first successful poll that shows them.
- **Removals** require `MILLPOND_INCLUDE_VALUES_REMOVAL_POLLS` (default 5) *consecutive successful* polls with the value absent. Failed polls freeze the countdown; a reappearing value resets it. Statically-pinned values are exempt regardless of endpoint state — a pin stays served even if the endpoint once served it and later dropped it; removing a pin is a config deploy.
- **Poll failures** keep the last-known-good set indefinitely; staleness is observable via `millpond_include_values_last_success_timestamp_seconds`.
- **Refused polls** (counted on `millpond_include_values_refused_total{reason}`) keep the set and advance nothing: empty arrays (`empty` — never removal evidence when endpoint-managed values are held; a pins-only set accepts an empty endpoint as a legitimate steady state), removals of more than half of the *endpoint-managed slice* at once (`bulk_removal` — measured against current minus endpoint-invisible pins; the refused poll's **additions still apply**, additions being the safe direction), and int↔str type changes (`type_flip` — a type-flipped set would fail the filter's cast against the column and drop whole batches).

Rollout is designed to be shadow-first: run `shadow`, watch `millpond_include_values_shadow_only_static` / `_shadow_only_remote`, and flip to `authoritative` once `shadow_only_static` equals the intentional pin *count* (`millpond_include_values_pinned_only` — the pins are logged at startup so membership is checkable) and `shadow_only_remote` matches the expected dynamic expansion. The shadow prober carries the same pins as authoritative mode, so its size/pending-removal gauges predict exactly the set the flip would serve. `millpond_include_values_pinned` / `_pinned_only` survive the flip (the shadow gauges don't), keeping pin/endpoint divergence observable in authoritative mode.

**Prune the static list to the intentional pins before flipping.** Every static value is a permanent pin: a static list that fully mirrors the endpoint at flip time leaves the endpoint with nothing it can ever remove — the damping machinery goes dead with `pending_removals` reading a healthy-looking 0. `pinned_only` at its expected count (vs `pinned` ≈ the whole set) is the tell. `millpond_include_values_mode` reports which mode each replica actually runs, so a fleet-level flip gate can't pass vacuously on a replica that never got the URL.

### Pre-write sort

Sorts the consolidated batch by one or more columns ascending, right before `sink.write()`. The sink sees pre-sorted data, which improves Parquet compression (especially for low-cardinality keys like `team_id`) and downstream reader predicate pushdown.

```
MILLPOND_SORT_BY=team_id,timestamp
```

Sort order is left-to-right (`team_id` primary, `timestamp` secondary). Direction is ascending only today; if you need descending, file an issue. PyArrow's sort is stable, so equal-key rows preserve their consume order.

If any sort field is missing from a batch's schema, the sort is skipped (records still flow through, just unsorted), `millpond_sort_skipped_total{reason="field_missing"}` increments by the record count, and a warning logs once per distinct missing-fields pattern (per pod lifetime — prevents log floods under sustained misconfiguration).

Per-flush cost is ~50–200 ms on a 256 MB / 30k-row batch. Peak memory roughly doubles during the sort because `pa.Table.take()` rewrites a fresh copy of every column; budget accordingly relative to the pod's memory limit.

### Column type coercion

JSON carries no type schema, so millpond infers a column's type from its values. When the values don't carry enough type information the inference diverges from the destination DuckLake column, and DuckLake's widening-only schema evolution then rejects the narrowing `ALTER` every flush (the insert stalls under DuckLake). `MILLPOND_TYPED_COLUMNS` pins named columns to a target type *before* the write, so the batch type matches the destination — the insert is a typed append with no DDL, and freshly-created tables get the right type from the start.

Format is comma-separated `column:type` pairs; supported types are `timestamptz`, `bigint`, `double`, `boolean`, `varchar`, `uuid`. No target is destination-restricted — every one of them has a native column type on both DuckLake and hoglake (unlike `MILLPOND_VARIANT_COLUMNS`, which is a startup error on hoglake). For re-pointing a consumer at the duckling backfill's `posthog.events` (its `events` table has 8 `TIMESTAMPTZ` columns and `project_id BIGINT`):

```
MILLPOND_TYPED_COLUMNS=timestamp:timestamptz,created_at:timestamptz,person_created_at:timestamptz,group0_created_at:timestamptz,group1_created_at:timestamptz,group2_created_at:timestamptz,group3_created_at:timestamptz,group4_created_at:timestamptz,project_id:bigint
```

Why those columns: date-times arrive as strings, so inference types them `VARCHAR` against a `TIMESTAMPTZ` column; and `project_id` is the one numeric column the producer serializes as explicit JSON `null` (no `skip_serializing_if`), so an all-null batch infers `VARCHAR` against `BIGINT`. Pinning both makes the re-point fully clean. (`person_mode`/`historical_migration` need no pin — they serialize as a string and an omitted-or-bool respectively, matching the table.)

**Column defaults.** The events producer omits some fields to mean their ClickHouse column default: `historical_migration` is sent only when `true`, and `group0_created_at` .. `group4_created_at` are usually absent. ClickHouse stores `false` and `1970-01-01 00:00:00` for those; millpond writes SQL NULL for an absent key unless told otherwise. `MILLPOND_COLUMN_DEFAULTS` names the default per column, as comma-separated `column=value` entries (`=`, because timestamps hold `:`). An absent key, a JSON `null`, and a column missing from the whole batch all become the default. A value that was sent but does not convert stays NULL and counts `errors_total{type="column_coercion"}`, so a producer defect never looks like a default. A producer key that differs only in case (`Historical_Migration`) is renamed to the configured spelling before coercion, so its value is pinned and kept, and every poll carries one spelling. Values are stripped of surrounding whitespace and cannot contain a comma (there is no quoting). Columns the destination reserves (`_inserted_at`; on DuckLake also `year`, `month`, `day`, `hour`) are refused at startup, and so are names the sink discards (a DuckLake `MILLPOND_VARIANT_COLUMNS` companion; on hoglake a `_hog`-prefixed name or one over 128 characters) and the keep and drop filter fields (`MILLPOND_FILTER_KEEP_FIELD_NAME`, `MILLPOND_FILTER_DROP_FIELD_NAME`): the fill runs before the filters, so a default there would turn absent values into matches. A poll of only `{}` records is skipped as before. Every listed column must also be pinned in `MILLPOND_TYPED_COLUMNS`, whose coercer parses the value at startup, so a value that does not convert is a startup error. `uuid` columns take no default. For the events tables:

```
MILLPOND_TYPED_COLUMNS=...,historical_migration:boolean,group0_created_at:timestamptz,group1_created_at:timestamptz,group2_created_at:timestamptz,group3_created_at:timestamptz,group4_created_at:timestamptz
MILLPOND_COLUMN_DEFAULTS=historical_migration=false,group0_created_at=1970-01-01 00:00:00,group1_created_at=1970-01-01 00:00:00,group2_created_at=1970-01-01 00:00:00,group3_created_at=1970-01-01 00:00:00,group4_created_at=1970-01-01 00:00:00
```

For the hoglake `events_raw` table, add the two ClickHouse `UUID` columns (`uuid` and `person_id`, both `UUID` in the events DDL) to the timestamp and id pins:

```
MILLPOND_TYPED_COLUMNS=uuid:uuid,person_id:uuid,team_id:bigint,project_id:bigint,timestamp:timestamptz,created_at:timestamptz,captured_at:timestamptz,person_created_at:timestamptz
```

`captured_at` is producer-side — an ISO string with no column in the ClickHouse DDL — and `project_id` is producer-side too and can arrive all-null, which is exactly the case that infers `VARCHAR` without a pin.

**The `uuid` wire form.** `uuid` accepts an enumerated set of shapes: the canonical hyphenated form, 32 hex digits without hyphens, and either of those wrapped in `{...}` or prefixed with `urn:uuid:`. The hex digits are case-insensitive; the `urn:uuid:` prefix is **not** (`URN:UUID:…` is refused). RFC 4122 variant and version bits are deliberately **not** validated — ClickHouse `UUID` is an opaque 128-bit value and PostHog writes both v4 and v7. Anything else is nulled, including the values `uuid.UUID` itself would silently remap: `urn:` or `uuid:` appearing anywhere in the string, hyphens at non-canonical offsets (`0123-4567-89ab-cdef-0123-4567-89ab-cdef` parses in the stdlib), radix prefixes (`0x…`), and PEP 515 underscores. It produces `pa.uuid()` — pyarrow's canonical UUID extension type, an extension over `fixed_size_binary(16)` holding the UUID's 16 big-endian bytes. (It has existed since pyarrow 18; millpond's floor is 21, set by pyhoglake 1.3.0.) That one wire form is correct on both destinations, which is why it is the one emitted:

| Destination | Result |
|-------------|--------|
| hoglake | The `uuid` column type. pyhoglake ≥ 1.3.0 answers a uuid column with `pa.uuid()` and accepts bare `fixed_size_binary(16)` as the same thing. |
| DuckLake | A native DuckDB `UUID` column. |

Plain `pa.binary(16)` — the same bytes without the extension type — is **not** used, and a batch that carries one is adopted into `pa.uuid()` rather than passed through. The reason is DuckLake: there the bare form lands as a `BLOB`, silently, from byte-identical data. On hoglake it would now survive either way, because `_prepare` casts to a schema that names `pa.uuid()` and that cast upgrades the bare form — but the coercer has one output type, not one per destination. (A `binary`/`large_binary` column whose values are all exactly 16 bytes is adopted the same way; other widths are nulled per value.)

**The uploaded parquet carries the UUID annotation** (pyhoglake ≥ 1.3.0; the encode moved into `prepare_append_tables` at 1.3.7 and the comparison with it, so the contract is unchanged — the footer is checked against the destination schema either way). pyarrow stamps `FIXED_LEN_BYTE_ARRAY(16)` + `LogicalTypeAnnotation.uuidType()` for `pa.uuid()` and nothing at all for `pa.binary(16)`, and that annotation is what an Iceberg reader — the Trino hoglake connector among them — binds a `uuid` column through. `HoglakeSink._prepare` casts each batch to `columns_to_arrow_schema(info.columns)`, and since 1.3.0 that schema names `pa.uuid()` for a uuid column, so the coercer's extension column passes through unchanged and the annotation reaches the file. 1.3.0 also accepts **both** spellings on append (`pa.uuid()` and bare `fixed_size_binary(16)`), so a mixed fleet where some pods predate this pin keeps writing to the same table. Before 1.3.0 the schema named `pa.binary(16)`, the annotation was lost, and writing it anyway had the file refused — the two sides had to move together, which is why the floor is a pin rather than a workaround here. (1.3.0 requires pyarrow ≥ 21, which is why millpond's pyarrow floor moved with it.)

**Downstream stages work on the storage array.** `pa.uuid()` is an extension type and pyarrow's compute kernels refuse one, so the two pre-sink stages reach past it to the `fixed_size_binary(16)` storage:

- `MILLPOND_SORT_BY` on a uuid-pinned column sorts the 16 big-endian bytes, which is bytewise-identical to canonical text order. A sort key whose type has neither a kernel nor sortable storage (a `list`, a `map`) now skips the sort with `millpond_sort_skipped_total{reason="unsortable_type"}` and one warning per key set, instead of killing the flush with its offsets uncommitted.
- `MILLPOND_FILTER_KEEP_FIELD_NAME` / `MILLPOND_FILTER_DROP_FIELD_NAME` on a uuid-pinned column compare the same bytes; the configured values are parsed as UUIDs first. A static filter value that is not a UUID is a **startup error** — without the check, the keep direction would drop every batch and the drop direction would stop denying, both silently and permanently. A value served later by a dynamic include-values poll cannot be refused at startup. It cannot match a uuid column under any encoding, so it is **dropped from the comparison and the rest of the set still applies** — the allowlist keeps admitting the teams that are on it, the denylist keeps denying the ones it can. That costs one `millpond_errors_total{type="filter_value_invalid"}` and one warning (deduped on field, set size and first offender — never on the values themselves, which an authoritative source rebuilds on every membership change). Only a set with *no* usable value left falls back to the filter's failure direction: the allowlist admits nothing, under its own `records_skipped_total{reason="filter_value_invalid"}` rather than `filter_field_missing`, so a bad include set never reads as a renamed column; the denylist denies nothing. One caveat on the startup check: `MILLPOND_FILTER_VALUES` is parsed as integers when every entry is all-decimal, and a UUID whose 32 hex digits happen to contain no letters (~1 in 10^7) is all-decimal — so such a value is refused at load even though it is a perfectly good UUID. Write it in canonical hyphenated form, which is never all-decimal.

**The pin is two-way on an existing hoglake table.** Neither hoglake nor Iceberg has a `string ↔ uuid` promotion in either direction, so on a table that already exists the LIVE column type wins and the batch column is rewritten to match it. Both directions are ordinary operations and both used to be a permanent wedge:

| Live column | Batch column | How you get there | What happens |
|---|---|---|---|
| `string` | `uuid` | Adding `<col>:uuid` to a table created from unpinned batches | Written back as **canonical lowercase hyphenated** text |
| `uuid` | `string` | Removing the pin (a rollback), or one pod on a mixed fleet still running the old config | Text parsed back to the 16 bytes |

Neither direction casts: `pa.uuid() → string` reinterprets the 16 bytes as UTF-8 and raises `Invalid UTF8 payload`, `string → fixed_size_binary(16)` raises `widths must match`. Both are deterministic on the batch, so the retry path correctly classifies them permanent — which means the flush died on attempt 1 with its offsets uncommitted and the restart re-consumed the same batch forever. Each rewrite bumps `millpond_errors_total{type="schema"}` every flush and logs once per column per direction. Values that are not UUIDs are nulled, in **both** directions, with `millpond_errors_total{type="column_coercion"}`: in the `string → uuid` row by the rewrite itself, and in the `uuid → string` row earlier, by the coercer, before the batch ever reaches a sink.

**Neither direction is byte-preserving**, and the `string → uuid` row is the one to watch: a rewrite normalizes. Only one of the five accepted input shapes survives unchanged — an already-canonical lowercase hyphenated string. Uppercase hex, bare 32 hex, `{…}` and `urn:uuid:…` all come back canonical lowercase hyphenated, because that is the only rendering 16 bytes have. If a downstream reader matches those columns as text, a pin applied and rolled back is a value change for it even where nothing was nulled.

**No DDL is attempted in either direction, so the pin does not change an existing column's type** — getting a real `uuid` column means creating the table with the pin in place (or recreating it).

The DuckLake sink has the same two directions and the same "live column wins" rule, implemented in `ducklake._align_uuid_columns`:

- **live `UUID`, batch VARCHAR** — parsed before the INSERT, by the same code the pin runs. Not optional: DuckDB's implicit VARCHAR→UUID cast is all-or-nothing, so one unparseable value raises `ConversionException` for the whole insert on every retry; it also refuses `urn:uuid:…`, which millpond's own grammar accepts.
- **live VARCHAR, batch `uuid`** — nothing to do. DuckDB casts UUID→VARCHAR natively and losslessly on INSERT and the rows land as canonical text. It costs one refused `ALTER … SET DATA TYPE UUID` per flush, counted on `millpond_errors_total{type="schema"}`, like any other pinned-vs-live mismatch.

Cost is ~11.8 ms per 27k-row column (~0.44 µs/value; ~23 ms for the `uuid` + `person_id` pair) — pyarrow compute has no hex-decode kernel, so the bytes come from a per-value length/offset check plus `bytes.fromhex`. That is under `MILLPOND_SORT_BY`'s 50–200 ms per flush and far under the flush budget at both the dev rate (~1.1k rec/s per pod) and prod (30k+). A batch containing an unparseable value falls to the shared per-value path and costs ~134 ms for 27k rows — the cold path, on a batch that is already anomalous.

The timestamp wire format is space-separated, UTC implied, with 0, 3, or 6 fractional digits depending on column/producer (e.g. `2024-01-01 12:00:00.123`); all parse. Each cleanly-coerced column increments `millpond_columns_coerced_total{target_type=...}` **once per column per batch** — a column with even one unconvertible value is not counted there at all, it increments `millpond_errors_total{type="column_coercion"}` instead (also once per column per batch, not once per bad value). The two are mutually exclusive per column per batch, so a column that is drifting reads as a flat `columns_coerced_total` next to a rising `errors_total`, never as both. Coercion is **non-fatal and type-consistent**: a present, configured column is always emitted as the target type — values that can't be cast (a producer format/type drift) are **nulled** (only the unconvertible ones; good values in the batch are kept), never left as the source type. That keeps buffered batches concat-compatible at flush and bumps `millpond_errors_total{type="column_coercion"}` so the drift is loud via metrics, without crashing the pod or risking offset commits past unwritten records. Columns absent from a batch or already the target type are left untouched, so the same map is safe across heterogeneous batches.

### VARIANT dual-write (JSON properties → shredded VARIANT)

JSON property blobs (e.g. PostHog `properties`) land as VARCHAR today. `MILLPOND_VARIANT_COLUMNS` dual-writes listed source columns into companion VARIANT columns so DuckDB can auto-shred common sub-fields into typed Parquet columns, without dropping the original string:

```
MILLPOND_VARIANT_COLUMNS=properties,person_properties
```

For each listed source present in a batch, millpond:

1. Keeps the original column as-is (VARCHAR JSON text)
2. `ADD COLUMN IF NOT EXISTS {name}_variant VARIANT` on the DuckLake table
3. Projects `try_cast(try_cast(col AS JSON) AS VARIANT) AS {name}_variant` on INSERT

Malformed JSON nulls only the VARIANT companion (the string column still lands). DuckDB shreds VARIANT on Parquet write automatically — no millpond-side shredding config. Existing tables get the companion column via schema evolution on the first dual-write flush; historical rows keep a NULL companion until rewritten.

Degrades without crash-looping when dual-write cannot run cleanly:

- Payload fields named `{name}_variant` (any casing — DuckDB identifiers are case-insensitive) are stripped non-fatally (`variant_companion_columns_dropped_total`; records still land minus the field) so a poison key cannot evolve a VARCHAR companion or bind-conflict the INSERT. Writers also strip any payload field whose *live* table column is VARIANT, so a pod whose `MILLPOND_VARIANT_COLUMNS` is unset or stale (mixed fleet) cannot corrupt a companion via the implicit VARCHAR→VARIANT cast. A batch left with zero columns by the strip is skipped whole (`records_skipped_total{reason="variant_companion_collision"}` — those records *are* lost and excluded from `records_written_total`) instead of crash-looping the partition.
- If `{name}_variant` already exists as a non-VARIANT type, or ADD COLUMN fails, that source is omitted from the VARIANT projection (string column still writes); `errors_total{type="schema"}` is bumped. DuckLake cannot `ALTER VARCHAR → VARIANT`.
- Integers in `(INT64_MAX, UINT64_MAX]` are **rewritten as JSON strings in the companion only** (`variant_values_coerced_total`); the source column keeps its original bytes, and every other field of the row keeps its normal type. `try_cast` is not protection here: such a value casts into a perfectly valid VARIANT and reads back fine, then overflows when DuckDB shreds VARIANT into typed Parquet columns on write — which crash-looped every prod NRT consumer on 2026-08-12 (offsets never advance, so one poison batch wedges the partition forever). That window is exactly the hazard: values at or below `INT64_MAX` (nanosecond timestamps, snowflake ids), above `UINT64_MAX` (DuckDB keeps those as VARIANT strings itself), and negatives all shred fine and are left alone. The rewrite happens in Arrow before the INSERT, so it also covers the *inlined* write path, where the value would otherwise commit into catalog state and only detonate later during `ducklake_flush_inlined_data`. Cost is one vectorized regex scan per flush (~10ms per 8k-row batch); rows are only JSON-parsed when that scan finds a candidate.
- As a backstop, if the INSERT still fails with an out-of-range conversion error, the flush is retried string-only (`variant_write_fallback_total`, `errors_total{type="variant_write"}`). This should stay at zero — the known residual is a non-string source column holding an unsigned integer above `INT64_MAX`, which the Arrow-side scan cannot reach — and the cost when it fires is the whole batch's companions plus an abandoned Parquet file. Only that specific error signature is absorbed; commit contention and IO failures propagate to the write-retry path, which classifies them and reloads the schema cache.

This is an opt-in migration step: readers can move from `json_extract(properties, …)` to `properties_variant."$browser"` (etc.) once the companion is populated, then a later cutover can drop the string column if desired. Dual-write (new column) is the supported path for that reason.

**Production caveats (canary first):**

- **Key cardinality / shredding.** DuckDB auto-shreds VARIANT from the structure it sees at Parquet write time. PostHog-scale `properties` have a long tail of custom keys; a flush can produce very wide Parquet schemas (hundreds–thousands of shredded leaf fields). Prefer canarying on a filtered consumer or lower-cardinality table before enabling fleet-wide on `events`.
- **Memory.** Dual-write keeps the VARCHAR column and materializes VARIANT at INSERT — peak flush memory is higher than string-only. Leave headroom vs `FLUSH_SIZE` and the pod limit when turning this on for large property blobs.
- **Test coverage.** Unit/integration dual-write tests exercise the SQL cast and companion DDL against plain DuckDB; they do not exercise DuckLake catalog DDL, Parquet shredding, or data-inlining edge cases. Validate shredding and file shape on a real DuckLake canary before relying on query performance.

## Adaptive Backpressure

The consume batch size automatically scales based on how full the pending buffer is relative to the flush threshold. When the buffer is empty, millpond consumes at full speed. As the buffer approaches the flush size, the batch size drops proportionally, smoothing throughput during catchup and traffic spikes. OOM prevention comes from bounding librdkafka's internal fetch buffer via `queued.max.messages.kbytes` (16MB per partition).

```
fullness = pending_bytes / flush_size
batch_size = max(10, int(CONSUME_BATCH_SIZE * (1.0 - fullness)))
```

Metrics: `millpond_buffer_fullness` and `millpond_consume_batch_size_current`.

## Performance

The hot path is all C/C++: librdkafka → orjson → PyArrow → DuckDB (zero-copy Arrow scan). Python is glue.

Message values may be plain JSON or LZ4-framed JSON (what the WarpStream repartition pipelines write); a framed value is decompressed before parsing, and plain values are untouched.

## Resource Footprint

| | Kafka Connect worker | Millpond pod |
|-|---------------------|-----------|
| Memory request | 4-8Gi (JVM heap) | 256Mi |
| Memory limit | 8-16Gi | 512Mi |
| Steady-state | ~4GB (JVM + framework + GC headroom) | ~250-300MB |

No JVM, no framework, no GC heap overhead. ~16x less memory per pod. The entire runtime is C/C++ libraries with a Python glue layer.

## Setup

Requires [Flox](https://flox.dev):

```bash
flox activate
just sync
just run
```

## Development

```bash
just fmt               # format code
just lint              # lint code
just test              # run unit tests
just test-integration  # run integration tests (in-memory DuckDB — fast, no docker stack)
just test-e2e          # run E2E tests (docker-compose, builds stack automatically)
just test-hoglake-integration  # hoglake sink vs a real hoglake server (throwaway stack, high ports)
just test-hoglake-e2e  # Kafka -> main.py -> hoglake end to end (same throwaway stack)
just ci                # format check + lint + unit tests
just up                # start docker-compose stack (DuckLake — plaintext Kafka)
just up-ssl            # start docker-compose stack (DuckLake — SSL Kafka, closer to prod)
just down              # stop docker-compose stack
just down-ssl          # stop SSL docker-compose stack
```

### SSL Kafka Testing

The `just up-ssl` recipe generates self-signed certs and runs Kafka with SSL listeners, matching the production MSK configuration. This exercises the `KAFKA_CONSUMER_*` env var override path that isn't tested with plaintext Kafka.

Requires Docker (uses `keytool` from the Kafka container image for cert generation).

### DuckLake Maintenance and state metrics

The `tools/` directory ships two DuckLake-only operational binaries inside the same image as the writer:

- **`tools/ducklake_maintenance.py`** — CLI for snapshot expiry (incl. Postgres-native `expire-snapshots`), file cleanup, orphan recovery, tiered compaction, fsck, and one-shot repairs (`repair-partition-values`, `dedup-deletions`, `purge-orphan-stats`, `drop-orphan-inline-tables`). Runs as a K8s CronJob.
- **`tools/ducklake_metrics.py`** — Catalog-side lake-state metrics, either as a long-running Prometheus-exposition daemon or in one-shot push mode (`--once`, POSTing to `DUCKLAKE_METRICS_PUSH_URL` — the per-tenant metrics CronJob path). By default (`--catalog-mode auto`) it reads the catalog over a direct Postgres connection and never opens DuckDB, so a catalog whose system tables have grown too large for the DuckLake ATTACH still reports; `--catalog-mode duckdb` keeps the DuckDB path for dev/file lakes and DuckDB-only user queries.

`tools/justfile` (copied to `/justfile` in the image) wraps both. Recipe groups:

- `interactive` — `shell`: a DuckDB shell wired to the DuckLake with the same session setup as the subcommands
- `lifecycle` — snapshot + file lifecycle: `expire`/`expire-snapshots` (+ chain-safe `expire-7d`), `cleanup`/`cleanup-all`/`cleanup-all-safe`, orphan handling (`find-orphans`, `heal-orphans`, `delete-orphaned-files`, `fsck`), `dedup-deletions`, `purge-orphan-stats`, `drop-orphan-inline-tables` (+ chain-safe `drop-orphan-inline-tables-default`), `repair-partition-values`, `maintain`, `checkpoint`. Destructive recipes print the target catalog and, on a TTY, demand confirmation.
- `compaction` — tiered `compact-to-tier-{1,2,3}` (+ dry-runs), `compact-all-tiers`, `compact-probe`, and chain-safe no-arg wrappers (`compact-all-tiers-default`) so the tenant-maintenance CronJob can run one flat recipe chain
- `bootstrap` — `bootstrap-indexes`: the DuckLake catalog btrees (compaction scans, snapshot-range reads, per-file joins) via `psql`, all `CREATE INDEX CONCURRENTLY IF NOT EXISTS`
- `metrics` — `ducklake-metrics` daemon recipes and chain-safe `metrics-once` for the per-tenant metrics CronJob

Subcommand and YAML schema reference and the full env-var contract live in [`tools/README.md`](tools/README.md). Both binaries reuse the writer's `DUCKLAKE_RDS_*` / `DUCKDB_S3_*` / `DUCKLAKE_DATA_PATH` env vars.

## Configuration

All configuration via environment variables.

### Core (always required)

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | yes | | Kafka broker addresses |
| `KAFKA_TOPIC` | yes | | Topic to consume |
| `REPLICA_COUNT` | yes | | Number of StatefulSet replicas (must match `spec.replicas`) |
| `MILLPOND_DESTINATION` | no | `ducklake` | Destination — `ducklake` or `hoglake`; anything else raises at startup. Case-insensitive; empty/whitespace falls back to `ducklake`. Only the selected destination's env group is read (stray vars from the other backend are ignored). |
| `FLUSH_SIZE` | no | `104857600` | Flush after this many bytes of accumulated Arrow data (default 100MB) |
| `FLUSH_INTERVAL_MS` | no | `60000` | Flush after this many ms |
| `GROUP_ID` | no | `millpond-{topic}-{table}` for `ducklake`, `millpond-{destination}-{topic}-{table}` otherwise | Kafka group.id — used for offset storage in `__consumer_offsets` only, no consumer group semantics. Changing this loses committed offsets and triggers full replay, which is why the DuckLake form is frozen. Non-DuckLake destinations carry the destination name so a shadow deployment (same topic, same table name, other destination) cannot share an offset namespace with the pipeline it shadows and split the partitions between them. |
| `KAFKA_AUTO_OFFSET_RESET` | no | `earliest` | Applied only when no offset is committed for a partition: `earliest` (backfill/catch-up) or `latest` (NRT consumers — don't replay the retention window). `KAFKA_CONSUMER_AUTO_OFFSET_RESET` is rejected at startup; use this var. |
| `KAFKA_CONSUMER_*` | no | | Passthrough to librdkafka: `KAFKA_CONSUMER_SECURITY_PROTOCOL=SASL_SSL` → `security.protocol=SASL_SSL`. `KAFKA_CONSUMER_QUEUED_MAX_MESSAGES_KBYTES` overrides the 16MB-per-partition fetch-buffer default. `sasl.mechanisms=OAUTHBEARER` enables the MSK IAM token callback. |
| `BROKER_SOURCE` | no | | Broker label attached to every metric (e.g. `msk`, `warpstream`) |
| `CONSUME_BATCH_SIZE` | no | `1000` | Max messages per `consume()` call — amortizes Python↔C boundary cost |
| `FETCH_MIN_BYTES` | no | `1048576` | Broker accumulates at least this many bytes before responding (1MB) |
| `FETCH_MAX_WAIT_MS` | no | `500` | Max broker wait when `fetch.min.bytes` not yet satisfied |
| `STATS_INTERVAL_MS` | no | `5000` | librdkafka internal stats emission interval (0 to disable) |
| `LOG_LEVEL` | no | `INFO` | Python log level (DEBUG, INFO, WARNING, ERROR) |
| `MILLPOND_HTTP_PORT` | no | `8000` | Port for the /metrics + /healthz + /readyz HTTP server. Exists for test harnesses running millpond as a host process; charts and probes depend on the default. |
| `MILLPOND_RECOVERY_STATE_PATH` | no | | Path to the durable SQLite writer ledger (native Hoglake only). Unset preserves the existing at-least-once path. When set, the pod runs destination-scoped ownership fencing, commit reconciliation and checkpoint recovery. The ledger also exposes verified-exclusion APIs, which are groundwork and are not wired into the writer loop yet; see [Writer recovery ledger](#writer-recovery-ledger-optional-native-hoglake). |

### DuckLake

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `DUCKLAKE_TABLE` | yes | | Target DuckLake table name |
| `DUCKLAKE_SCHEMA` | no | `main` | Target DuckLake schema |
| `DUCKLAKE_DATA_PATH` | yes | | S3 path for DuckLake data files |
| `DUCKLAKE_CONNECTION` | yes | | DuckDB connection string |
| `DUCKLAKE_RDS_HOST` | yes | | Postgres host for DuckLake metadata |
| `DUCKLAKE_RDS_PORT` | no | `5432` | Postgres port |
| `DUCKLAKE_RDS_DATABASE` | no | `ducklake` | Postgres database name |
| `DUCKLAKE_RDS_USERNAME` | no | `ducklake` | Postgres username |
| `DUCKLAKE_RDS_PASSWORD` | yes | | Postgres password |
| `DUCKLAKE_MAX_RETRY_COUNT` | no | `100` | DuckLake commit-retry budget (`SET ducklake_max_retry_count`). DuckLake's own default of 10 starves multi-writer deployments — losers of the snapshot-id race surface as `ducklake_snapshot_pkey` duplicate-key errors. Must be positive. |
| `DUCKLAKE_RETRY_WAIT_MS` | no | `250` | Wait before each DuckLake commit retry (`SET ducklake_retry_wait_ms`). Must be positive. |
| `DUCKLAKE_RETRY_BACKOFF` | no | `1.0` | Growth factor of that wait per retry (`SET ducklake_retry_backoff`). DuckLake's own default, 1.5, is uncapped: retry 22 alone sleeps ~8 min, on the consume loop's only thread, so the pod goes silent and is killed by the liveness probe. Must be >= 1.0. Startup refuses a count / wait / backoff whose worst-case sleep (x 3 outer attempts) exceeds the 480 s liveness deadline. |
| `DUCKLAKE_PARTITION_BY` | no | | Hive-style partition expression (e.g. `year(_inserted_at),month(_inserted_at),day(_inserted_at),hour(_inserted_at)`). Applied via `ALTER TABLE SET PARTITIONED BY` on first write. |
| `DUCKDB_S3_ACCESS_KEY_ID` | yes | | Static S3 access key for DuckDB |
| `DUCKDB_S3_SECRET_ACCESS_KEY` | yes | | Static S3 secret for DuckDB |
| `DUCKDB_S3_REGION` | no | | S3 region |
| `DUCKDB_S3_ENDPOINT` | no | | S3 endpoint override (MinIO, etc.) |
| `DUCKDB_S3_USE_SSL` | no | | `true` / `false` |
| `DUCKDB_S3_URL_STYLE` | no | | `vhost` / `path` |

### Hoglake

Read only when `MILLPOND_DESTINATION=hoglake`. Names are validated at startup against the server's identifier rules (catalog: `[a-z][a-z0-9_-]{0,62}`; namespace/table: `[A-Za-z_][A-Za-z0-9_-]{0,127}`).

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `HOGLAKE_URL` | yes | | Control-plane base URL (`/v1` is appended by the client) |
| `HOGLAKE_CATALOG` | yes | | Catalog name |
| `HOGLAKE_NAMESPACE` | yes | | Namespace (created on first write if absent) |
| `HOGLAKE_TABLE` | yes | | Table name (created on first write from the batch schema + `_inserted_at`) |
| `HOGLAKE_DATA_PATH` | no | | When set, a missing catalog is created with this data path on first write. Unset: a missing catalog is a startup-shaped error (catalog provisioning stays an ops decision). Validated as an `s3://bucket/prefix` URI at startup: it is frozen into the catalog row at creation and hoglake has no delete-catalog route, so a typo mints a permanently unusable catalog under a name nobody can reuse. |
| `HOGLAKE_S3_ACCESS_KEY` | no | | S3 access key for the parquet write path (pyhoglake writes the files; separate from the DuckLake `DUCKDB_S3_*` vars). Optional, but only together with the secret key — see below. An empty or whitespace-only value counts as unset, like the endpoint and region. |
| `HOGLAKE_S3_SECRET_KEY` | no | | S3 secret key. Set both keys or neither; one without the other is refused at startup, naming both variables. Empty counts as unset here too — a chart rendering `value: ""` for an absent Secret means "use the credential chain". |
| `HOGLAKE_S3_ENDPOINT` | no | | S3 endpoint override (MinIO etc.); unset = AWS. Independent of the keys. |
| `HOGLAKE_S3_REGION` | no | | S3 region. Independent of the keys. Under the default credential chain the SDK falls back to `AWS_REGION`, which the IRSA webhook injects, so this is not strictly required — set it anyway, so a pod pointed at a bucket in another region fails the startup probe instead of signing for the wrong one. |
| `HOGLAKE_PARTITION_BY` | no | | Comma-separated partition expression mapped to hoglake transforms at table creation: bare `col` (identity), `year(col)`/`month(col)`/`day(col)`/`hour(col)`, `bucket(col, N)`. Anything outside that vocabulary refuses startup with a clear error — never a per-batch failure. Typical: `team_id,month(_inserted_at)`. |
| `HOGLAKE_MAX_RETRY_COUNT` | no | `6` | Write-path retry attempts. The DuckLake counterpart tunes an *inner* loop under millpond's 3 outer attempts; hoglake has no inner loop, so this IS the budget. Must be positive, and bounded with the timeout below. |
| `HOGLAKE_REQUEST_TIMEOUT_S` | no | `45` | Per-request HTTP timeout for the catalog client. Deliberately above pyhoglake's hardcoded 30s, which equals the server's own commit-lock admission bound: at an equal timeout the client gives up at the instant the server would have answered `503` + `Retry-After`, so its explicit backpressure signal is nearly unreachable and arrives as a transport failure instead. |
| `HOGLAKE_AUTH_TOKEN_URL` | no | | The issuer's OAuth token endpoint, for client credentials (hoglake's [docs/auth.md](https://github.com/PostHog/hoglake/blob/main/docs/auth.md), "Clients"). Set together with the two below; millpond exchanges them for a short-lived token, caches it until shortly before it expires (60 s early, at most a fifth of its lifetime, counted from when the mint was sent), re-mints once on a 401, and waits out the token endpoint's backpressure (429 `slow_down`, 503) for its `Retry-After`, with jitter, up to 6 requests and 60 s before raising. |
| `HOGLAKE_AUTH_CLIENT_ID` | no | | The client credential's id. |
| `HOGLAKE_AUTH_CLIENT_SECRET` | no | | The client credential's secret. One of the three without the other two is refused at startup, naming the missing ones. |
| `HOGLAKE_AUTH_AUDIENCE` | no | `hoglake` | The `audience` requested with client credentials; only meaningful with them. |
| `HOGLAKE_AUTH_TOKEN` | no | | A fixed bearer token instead of client credentials — what `hoglake-server token mint` prints for a standalone server. Never refreshed: when it expires the catalog answers 401 and the flush fails. |
| `HOGLAKE_AUTH_TOKEN_FILE` | no | | A fixed token read from a file (a mounted Secret), re-read when the file changes or when the catalog answers 401, so a rotation needs no restart. Must be readable and non-empty at startup. Exactly one of client credentials, `HOGLAKE_AUTH_TOKEN` or `HOGLAKE_AUTH_TOKEN_FILE`, or none. |
| `HOGLAKE_COMPRESSION` | no | `zstd` | Parquet codec for every object a flush writes: `zstd`, `snappy` or `none`. millpond always passes it, because pyhoglake's own default is pyarrow's SNAPPY, ~4x larger than zstd-3 on prod-us events. zstd-3 costs ~1.9x snappy's encode time (synthetic benchmark), a few seconds per 2 GiB flush. The allowed set is pyhoglake's (`pyhoglake.parquet_write_options`): the codecs hoglake compaction can decode and a writer can afford to encode. `load()` validates through that same function, so a bad value, or a pyhoglake too old to take a codec, fails the pod at start rather than on its first flush. `snappy` reproduces the pre-knob bytes exactly. The codec is logged at startup and recorded as `codec=` in every snapshot message. |
| `HOGLAKE_COMPRESSION_LEVEL` | no | `3` for zstd, else unset | zstd level, 1–9. Refused for `snappy` and `none`. Encode time rises steeply with the level (zstd-9 ~4x zstd-3 on the synthetic benchmark) and is spent inside the flush's liveness budget. |
| `HOGLAKE_DEFERRED_STATS` | no | `true` | `true` or `false` (case-insensitive; anything else refuses startup). Passed as `deferred_stats=` to every `prepare_append_tables`. See [Deferred column stats](#deferred-column-stats). Requires a hoglake **server** at 1.4.6 or later (see [Deferred column stats](#deferred-column-stats)). `false` is the rollback: stats ship inline in the commit exactly as before. Logged at startup and recorded as `stats=deferred` / `stats=shipped` in every snapshot message. On an [object-prefix table](#object-prefix-tables) `true` never registers a file `pending`: pyhoglake registers every stat for a file of 1 MiB or more and the prefix field's alone below that, and the file is `provided` at commit. |
| `MILLPOND_HOGLAKE_VARIANT_ON_INVALID` | no | `null` | `null` or `raise` (case-insensitive; anything else refuses startup). What a flush does with a row whose JSON text cannot be encoded into a live `variant` column — see [VARIANT columns](#variant-columns). `null`: the row lands with SQL NULL in that column, the rest of the row intact, counted on `millpond_variant_invalid_total{reason}`. `raise`: the flush fails permanently on that row (one attempt, no retry, the final flush skipped, offsets not committed; the pod exits non-zero and the partition does not advance until the record is gone from the topic). Passed as `variant_on_invalid=` to every `prepare_append_tables`. A table with a **NOT NULL** variant column is refused at resolve under either policy (see below). Logged at startup. |
| `MILLPOND_CLOCK_RECEIPTS_DSN` | no | | Read-only PostgreSQL DSN for staged clock receipts. Only accepted with `MILLPOND_DESTINATION=hoglake`, without record filters, and with durable recovery integration configured; the DSN alone does not activate standalone staged publication. See [Staged clock receipts](#staged-clock-receipts). |
| `PYHOGLAKE_VARIANT_CODEC` | no | `auto` | pyhoglake's own variable, not millpond's: which codec encodes variant rows. `auto` uses the Rust `pyhoglake-variant-codec` (the `variant-codec` extra millpond pins; the image asserts it is importable at build) and falls back to pyhoglake's Python encoder where the wheel is absent; `native` requires the Rust codec (a refusal — no wheel, or a declaration it does not take — is a **permanent** flush failure, not retried); `python` never uses it. Read once at import. The codec the process resolved to is logged at startup, is the `backend` label of `millpond_variant_encode_seconds` and `millpond_variant_codec_info`, and when it is `python` the sink **refuses to resolve a table with a variant column** unless `MILLPOND_ALLOW_PYTHON_VARIANT_CODEC=true` (a string-only table is unaffected). Recommended in prod: `native`, so a missing wheel is a loud failure rather than a 6–10x slower pod. Per-call routes to Python under `auto` (a plan the Rust codec does not take, text that is not UTF-8) do not change the label; they count on `millpond_variant_codec_routed_to_python_total{op,reason}`. |
| `MILLPOND_ALLOW_PYTHON_VARIANT_CODEC` | no | `false` | `true` or `false` (case-insensitive; anything else refuses startup). Whether a pod whose variant codec resolved to pyhoglake's **Python** encoder may write a table with a `variant` column. The default refuses at resolve — the first write, an alter receipt or a TTL re-read that finds a variant column — permanently and naming the fix, under the same rule as the NOT NULL check; a string-only table never encodes and is not refused: the Python encoder is 6–10x the Rust codec's CPU per whale-shaped row, which halves a pod's throughput and turns a 2 GiB flush into a minute or more of consume-thread pause with nothing in the logs but a label. `true` is for a deliberate canary or a platform the wheel does not cover. Ignored on the DuckLake destination. |
| `PYHOGLAKE_VARIANT_SHADOW` | no | `0` | pyhoglake's own variable: a fraction (0 to 1) of the native codec's calls to re-encode in Python and compare, byte for byte. A disagreement uses Python's result and counts on `millpond_variant_codec_fallback_total{reason="shadow_mismatch"}`; the calls and rows compared are `millpond_variant_shadow_calls_total` / `millpond_variant_shadow_rows_total`, and the seconds it cost `millpond_variant_shadow_seconds_total` (not part of `millpond_variant_encode_seconds`). Pure CPU cost on the flush thread; for canarying the Rust codec, not for steady state. |
| `PYHOGLAKE_UPLOAD_CONCURRENCY` | no | `64` | pyhoglake's own variable, not millpond's, but validated at `config.load()` the same way every millpond knob is: pyhoglake reads it on the upload path and refuses a bad value as a permanent client-side error, so an unvalidated typo starts the pod cleanly and crashes its first flush. Must be a positive integer; it is capped at the flush's group count anyway, so a value wider than the fan-out only costs threads. |

`HOGLAKE_MAX_RETRY_COUNT` x (`HOGLAKE_REQUEST_TIMEOUT_S` + a per-attempt encode-and-upload allowance) bounds how long one flush can sit inside `sink.write()`, and the consume loop is single-threaded: the liveness probe fails the pod after 480s without a poll. **`load()` refuses a combination that can exceed it** at startup — the defaults come to ~429s of the 480s, leaving ~51s of margin. The allowance is charged *per attempt* because a hoglake retry rebuilds rather than replays whenever the server refuses the commit as `ddl_since_read_snapshot`: the uploaded payload is discarded and the next attempt re-encodes and re-uploads the whole fanout. That term is why the default is 6 rather than 8 — under a model that priced the local work at zero, 8 fit by about 6 seconds, which is inside the error bar of every term in it, and the failure being guarded against is a `SIGKILL` mid-flush with nothing in the pod's own logs. **The per-attempt allowance is measured at runtime, not only assumed:** the startup model prices it at a 20 s floor (the native codec on a whale flush), but `main._write_with_retry` re-reads the sink's `write_flush_deadline()` after every failed attempt, and the sink answers with `max(20 s, 1.5 x the wall time of its last prepare)` — encode and upload, success or failure — so a flush whose first attempt took 90 s reserves 135 s for the second and the loop stops its ladder early rather than starting an attempt the liveness probe will kill. Under client credentials the reservation also carries a token mint, which runs before the attempt's first catalog request and outside its timeout: the whole 60 s mint budget when the cached token falls due within the next gap and attempt, otherwise one mint request's 10 s timeout (the re-mint a 401 forces). VARIANT is why: the encode is per-attempt work whose size is the batch's, not a property of the code.

**The startup check is a sanity model; the enforcement is a wall clock at runtime.** Three costs are invisible to `attempts x (timeout + prepare)`: `Retry-After` floors each backoff *gap* and only the gap is clamped (at 30s), so six attempts and five floored gaps already exceed the budget on their own; a rebuild — which every `ddl_since_read_snapshot` refusal forces — re-resolves the namespace and table and re-reads the shape, each under its own HTTP timeout; and boto3 retries four times at a 30s read timeout *per object* while `prepare_append_tables` waits for every in-flight upload before it re-raises, so a stalled object store can hold one prepare well past its allowance. Each is bounded alone and none of them together. So before every backoff sleep the retry loop asks whether elapsed + that sleep + the next attempt's reservation would pass `480s - 30s` of margin, and if it would, it stops and re-raises the last error. The outcome is the one exhausting the attempts already gives — crash, restart, replay from Kafka, offsets never advanced — except that it happens while the process can still say why, logged as `flush_deadline_exceeded=true` with the attempts used and the elapsed time, and counted on `millpond_errors_total{type="flush_deadline_exceeded"}`. DuckLake does not publish a deadline (its outer three attempts cannot approach it, and it carries its own inner bound), so that path is unchanged.

**The object-store keys are optional, and optional as a PAIR.** Set both for static credentials — that is the MinIO shape, used by local dev and CI. Set neither and pyhoglake passes no key to pyarrow's `S3FileSystem`, which falls through to the AWS SDK's default credential chain; in Kubernetes that is the ServiceAccount's web-identity token (IRSA), the same way the hoglake server itself authenticates, so a pod needs no Secret at all. One key without the other is refused at startup, naming both variables. pyarrow would refuse it too (`S3FileSystem(access_key=...)` with no secret raises `ValueError`), but only when pyhoglake first builds the filesystem and in a message that names neither variable — the config check just moves that to the front and says which half is missing. `HOGLAKE_S3_ENDPOINT` and `HOGLAKE_S3_REGION` are independent of the choice.

**The minimum grant is small.** The sink needs `s3:PutObject` under its data path, plus `s3:AbortMultipartUpload` so an interrupted multipart upload can be cleaned up, and nothing else — it never lists the bucket, and the catalog (not the client) owns every read. The grant is the same whichever transport a given object takes: with boto3 present (the `pyhoglake[fast-upload]` extra, which millpond pins) an object at or under 8 MiB is one `PutObject` and a larger one is a multipart upload. The startup probe below issues a real write under that grant.

**Authenticating to the catalog.** A hoglake server verifies bearer JWTs from its configured issuer when `HOGLAKE_AUTH_MODE` is `warn` or `enforce` ([hoglake's docs/auth.md](https://github.com/PostHog/hoglake/blob/main/docs/auth.md), "Clients"). millpond attaches one credential to every catalog request through pyhoglake's `auth=`, chosen by the `HOGLAKE_AUTH_*` settings: **client credentials** (`HOGLAKE_AUTH_TOKEN_URL` + `_CLIENT_ID` + `_CLIENT_SECRET`, the production shape — a long-lived credential from the issuer, short-lived tokens on the wire, cached and re-minted by `hoglake.ClientCredentialsAuth`, which also waits out the issuer's `slow_down` so a fleet restart does not crash-loop on the token endpoint's rate limit), a **fixed token** (`HOGLAKE_AUTH_TOKEN`, as `hoglake-server token mint` prints for a standalone server), or a **token file** (`HOGLAKE_AUTH_TOKEN_FILE`, a mounted Secret that is re-read when it changes or when the server answers 401, so a rotation needs no restart). Exactly one source, or none: with none set millpond sends no `Authorization` header, which a server in `off` or `warn` accepts and `enforce` refuses with 401 — surfaced by the startup resolve, before readiness. Mixing sources or setting part of the credential trio is refused at startup with the variables named. The write-path client and the peek client share one credential object, so client credentials mint one token per lifetime, not one per client. The startup log records the source (`hoglake catalog identity source: client_credentials`), never the secret.

**Append-only table tokens.** A credential minted for one table (hoglake's docs/auth.md, "Append-only table tokens": `append` on the catalog plus a `tab` grant naming the table's uuid) is enough for millpond to run: it reads the catalog, GETs its table and commits through `POST …/commit/prepared`, which is every route such a token may use. The resolve goes straight to the table GET (no namespace listing, which the token may not make); every commit carries `expected_table_uuid` (the incarnation the pod resolved), no `deletes`, and files only under `<data_path>/data/<namespace>/<table>/`. It may not create the table, declare its layout or ALTER it: a missing table or layout stops the pod at its FIRST FLUSH, naming the remedy, and a new column is held (below). Not at startup: the constructor proves only the catalog and object storage, and the table GET (with the grant and the layout check) is the first write's, so a pod that is ready has not yet validated its table. One refused request remains: pyhoglake's retention read (`GET …/options`) answers 403, once a minute per pod, and pyhoglake assumes a 30-minute retention instead, which only makes its cached read basis refresh earlier. The `HOGLAKE_S3_*` credentials are object-store credentials only; they have nothing to do with reaching the catalog.

#### Staged clock receipts

Setting `MILLPOND_CLOCK_RECEIPTS_DSN` makes every staged row wait for a committed source receipt before publication. The DSN is accepted only with `MILLPOND_DESTINATION=hoglake` and when neither `MILLPOND_FILTER_KEEP_FIELD_NAME` nor `MILLPOND_FILTER_DROP_FIELD_NAME` is set: record filters can drop copies per offset, so they cannot prove every delivered copy was published.

Standalone staged publication is disabled: setting `MILLPOND_CLOCK_RECEIPTS_DSN` alone is not sufficient, and millpond refuses to start unless durable recovery integration is configured. Durable recovery is required because a staged attempt that crosses a process boundary must prove which copies were already published before replaying receipt checks or publication.

Staged writers require a destination credential that can read commit receipts (`GET /catalogs/<catalog>/commit/receipts/<key>`) and snapshots. Durable recovery probes the commit-receipt route at startup and refuses a credential that receives HTTP 403 before consuming; staged publication verifies stored receipt evidence through those routes. Append-only table tokens do not grant those reads, so they cannot run a staged writer, and staged recovery has no table-file listing fallback. A first publication under an append-only token may still proceed at the sink level without receipt reads, but it is not a supported staged-writer configuration.

Staged conversion rejects payloads above its canonical scan budgets (object members, containers, scalar array elements, numeric token length) or its projected Arrow batch budget as `unsupported_payload`. Any rejected message holds the whole flush under `staging_conversion` until the offending payload is removed or the budget is changed.

millpond opens a read-only transaction and only `SELECT`s from `clock_receipts`; the credential needs `SELECT` on that table and nothing else. The expected schema is:

```sql
CREATE TABLE clock_receipts (
    team_id bigint NOT NULL,
    target_generation text NOT NULL,
    source_id text NOT NULL,
    copy_id text NOT NULL,
    inserted_at timestamptz(6),
    _source_inserted_at_version smallint NOT NULL,
    recorded_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (team_id, target_generation, source_id, copy_id)
);
```

`target_generation` is the destination hoglake table's UUID (the table incarnation, not its name); receipts carrying another generation are ignored. `inserted_at` is copied verbatim, including SQL NULL as an explicit source null, and is paired with `_source_inserted_at_version = 1`. Only rows with `expires_at > now()` are active. The lookup is bounded to 10 seconds in total; missing, expired, conflicting or malformed evidence holds the staged flush before publication, and a lookup that exceeds its deadline holds it as well.

Semantics on the hoglake path:

- **Text by default, VARIANT where the table says so.** `properties` and every other JSON payload lands as a string column, exactly as the arrow converter produces it — unless the live table declares that column `variant`, in which case the same string is written into it as a Variant value in the column's declared shredded layout. See [VARIANT columns](#variant-columns). `MILLPOND_VARIANT_COLUMNS` (the DuckLake companion dual-write) combined with `MILLPOND_DESTINATION=hoglake` is a startup error: there is no companion and no knob here, the table's declaration is the configuration.
- **Startup.** The catalog is resolved when the sink is constructed, so a wrong `HOGLAKE_URL`, an unreachable control plane or a missing catalog (without `HOGLAKE_DATA_PATH`) fails at startup rather than on the first flush, after the pod has passed its probes and built lag.
- **Credential probe.** The catalog resolve proves the control plane is reachable and says nothing about object storage, and pyarrow resolves S3 credentials lazily — so a role without the write grant used to surface as an S3 403 on the first upload, at the same bad moment. The constructor therefore performs a zero-byte upload of a marker object at `<data_path>/_millpond/probe` and refuses to start if it fails. Not literally one `PutObject`: pyarrow's `open_output_stream` opens a multipart upload eagerly, so an empty stream closes as CreateMultipartUpload → UploadPart(1, 0 bytes) → CompleteMultipartUpload (one empty part, which S3 and MinIO both accept), all three authorised by `s3:PutObject`. An upload rather than a listing, for three reasons: it exercises the grant the flush path needs under the sink's own credentials; it tests the grant the sink actually has, never `ListBucket`; and it cannot pass on a bucket that does not exist — pyarrow's listing maps a `NoSuchBucket` 404 onto an empty prefix, so a typo in `HOGLAKE_DATA_PATH` read as healthy and then failed on the first flush, after the catalog row had frozen the bad path. The marker key is fixed, so every boot overwrites it: at most one object per catalog data path, and hoglake never touches objects it did not register (`cleanup` drains only server-queued paths, `verify` is metadata-only), so it is inert rather than orphan debt. The refusal names the marker path, the catalog, the credential source in use and the SDK's own error text, plus the setting to look at — the bucket on `NoSuchBucket`, `HOGLAKE_S3_REGION` / the pod's `AWS_REGION` on `AuthorizationHeaderMalformed` or `PermanentRedirect`, and the static `HOGLAKE_S3_*` keys on `InvalidAccessKeyId` / `SignatureDoesNotMatch`. It is not retried and it is not a liveness check: a missing grant is config, and config does not heal by waiting. The probe's one log line is also the startup record of the credential source (never the key). There is no metric.

  One thing it stopped proving at pyhoglake 1.3.7, stated because the old claim was that it was *mechanically* the write path's own call: the flush now uploads small objects through boto3's `put_object`, while the probe still uses `open_output_stream`. The grant is the same and the explicit configuration is the same — pyhoglake builds both clients from one `S3Config` and gives them the same keys, endpoint override (with the same path-style addressing) and region, and refuses ambient `AWS_ENDPOINT_URL*` on both sides so one flush can never split across two stores. What differs is the credential *chain* underneath: botocore's for the fast path, the AWS C++ SDK's inside Arrow for the probe. For a static-key or keys-absent-under-IRSA deployment both resolve the same identity, which is every millpond deployment; the divergence worth knowing about is region, where botocore falls back to its own default and leans on S3's redirect while Arrow resolves the bucket's — so set `HOGLAKE_S3_REGION` explicitly even under IRSA.
- **Bootstrap.** First write ensures namespace → table (concurrent creation by other pods is tolerated at every level) and declares the partition spec + sort order in one alter with field ids resolved from the created schema, then verifies the result. A partition column missing from the schema is fatal; a missing sort field skips the sort-order declaration with a warning (batches are still pre-sorted on present fields).
- **Reconciliation.** Creation is two round trips, so a failure between them leaves a table that exists and has no layout. Every later resolve therefore compares the live partition spec and sort order against config: a match proceeds, an unspecced table that config says should be specced gets its declaration (the recovery), and any genuine divergence — a changed `HOGLAKE_PARTITION_BY`, a changed bucket count, a partitioned table under a config that says nothing — is fatal and stays fatal, with the live spec printed in `HOGLAKE_PARTITION_BY`'s own grammar. The intent is that a config typo can never leave a permanently unpartitioned table behind. Two consequences to plan for: **changing the partition spec of a live table is not supported by changing config** (point the pipeline at a new table), and a table whose sort order was declared by something else needs `MILLPOND_SORT_BY` set to match.
- **Publication.** Each flush is a prepared upload plus one idempotent commit keyed on its Kafka offset range — see [Destination](#destination) for what that guarantees and what it orphans.
- **Zero catalog reads per steady-state flush.** The flush path needs the destination's columns and specs, and used to read them twice per flush: once at the top of `_prepare` and again in a pre-commit check that the table had not moved under the uploaded payload (plus pyhoglake's own catalog head read). On prod-us each of those carried a live-totals scan — a count and two sums over every live file row, ~15M of them. Now the shape is cached on the sink and the commit carries the `read_snapshot` it was resolved at, which is what makes caching safe rather than optimistic: the server's conflict check on that basis is exactly the question the re-read was asking ("has anything altered, dropped or recreated this table since I looked"), and anything that has comes back as a typed refusal — `ddl_since_read_snapshot`, `table_recreated`, or 410 when the basis itself expired — with zero rows written. The sink then drops its cached shape and the flush rebuilds against a fresh read. Every read it does make passes `totals=False`; the writer has never read a total.

  **The cache has a TTL, and it is load-bearing rather than hygienic.** The conflict window only covers drift *inside* it, and `read_snapshot` comes from pyhoglake's writer cache, which refreshes itself at half the catalog's snapshot retention. Past such a refresh the basis sits *ahead* of an older `ALTER`, so a partition-spec change the sink has not noticed would be outside the window — and nothing on the file or in the request records which transform a partition value was computed under, so the server would accept the files and stamp them with the live `spec_id` while they carried values from the superseded spec. Silent, permanent mis-pruning of every future scan. The sink therefore re-reads at a *quarter* of the retention, half of pyhoglake's threshold, which makes the invariant "this cache is never staler than pyhoglake's" hold by construction (every refresh here goes through `Table.info()`, which re-seeds that cache in the same call). That periodic re-read is also the only point at which a long-lived pod re-checks config against the live layout, so the "a pod that disagrees with the table it writes to stops" rule below now fires on a running fleet and not only at pod start. In steady state it is still zero reads per flush — one read per quarter-retention per pod.

  Precisely what is covered by what: **column** drift needs no TTL (pyhoglake builds the destination schema from its own read and compares it against the encoded parquet footer, so an unseen column is a `ValidationError` the alignment self-heal answers); **spec** drift is covered by the TTL *plus* the conflict window, as above; a **drop + recreate** is covered by neither, because the conflict scan keys on the resolved (new) table id — it is closed solely by `expected_table_uuid` → 409 `table_recreated`. A cache stale within the TTL costs at most one refused flush's uploads; a cache stale *past* it is what the TTL exists to make unreachable.
- **Snapshot message.** Every commit records an author (`millpond/<table>/<ordinal>`) and a message. The message says what the flush was and where it came from in Kafka:

  ```
  records=26402 files=31 partitions=31 arrow_bytes=268435456 codec=zstd-3 stats=deferred trigger=size millpond=v0.0.42 table=6f1b6d2e-4c5a-4f3e-9b7a-2d8c1e0a4f77
  offsets clickhouse_events_json p3:4128819-4155470 p19:4130021-4156802 ... (32)
  ```

  Line 1 is a fixed sequence of `key=value` pairs, in that order, and no value holds a space. `records` is the rows the flush published; `files` the objects it wrote; `partitions` how many partition tuples the fanout produced (`0` on an unpartitioned table, and equal to `files` on a partitioned one, because the fanout writes one object per tuple); `arrow_bytes` approximately the size the flush gate measured, taken from the Arrow batch after consolidation (the concat, its type promotion and the sort all move it a little, typically under 1%, more when the batch carried schema drift); `codec` the parquet codec and level the objects were written with (`HOGLAKE_COMPRESSION`); `stats` how the files registered their column stats (`deferred` or `shipped`, `HOGLAKE_DEFERRED_STATS`); `trigger` why the flush happened now (`size`, `interval`, `final` for the flush at shutdown, or `unknown`); `millpond` the running version (`MILLPOND_SERVICE_VERSION`, else the package version); and `table` the destination table's incarnation, so two flushes of one offset range into a dropped-and-recreated table do not read as the same publication. Line 2 lists every partition range the flush covered, sorted by partition number, with the topic named once and the range count at the end; a flush that spanned more than one topic gets one such line per topic. The offset ranges are the only record of which Kafka positions a snapshot holds, so this is what answers "is offset X in the lake", audits a replay after a crash, and reconciles a gap. The offsets line is bounded at 16 KiB, which holds about 780 ranges — one pod owning every partition of a 512-partition topic writes about 10.5 KiB and is never truncated. Over the bound the line keeps the ranges that fit and ends with `... (+<k> more)`; the summary line is never truncated. The message is the same text on every attempt of one flush, so a retry cannot describe its flush differently from the commit that landed.
- **DDL attribution.** Every DDL millpond issues — catalog, namespace and table creation, the partition-spec / sort-order declaration, `add_column` and `promote_column` — carries the same author as the commits and a message naming why it happened and the configuration that produced it, each setting by its environment variable (`unset` when it is):

  ```
  first flush of clickhouse_events_json: create table posthog.events with 112 columns from the batch; HOGLAKE_PARTITION_BY=day(timestamp); MILLPOND_SORT_BY=team_id,timestamp; MILLPOND_TYPED_COLUMNS=uuid:uuid,person_id:uuid
  first flush of clickhouse_events_json: declare partition spec and sort order; HOGLAKE_PARTITION_BY=day(timestamp); MILLPOND_SORT_BY=team_id,timestamp
  schema evolution from clickhouse_events_json: add columns browser_name (string), os_name (string)
  schema evolution from clickhouse_events_json: promote column count from int to long
  ```

  A table found without the spec config asks for (a bootstrap that died between the create and the declaration) is declared with `recovery for <topic> (table exists without its partition spec)` (or `sort order`) in place of `first flush of <topic>`. The text holds no clock and nothing per-attempt, so a retry and a second pod racing the same DDL describe it identically.
- **Evolution.** New batch columns become a single batched `add_column` alter (one DDL commit for the whole drift, falling back to per-column if the batch is refused); `int→long` / `float→double` live-type mismatches → `promote_column`; failures degrade per column (logged + `millpond_errors_total{type="schema"}`). Two refusals are never degraded, because dropping the column and committing the offsets loses its values for good. A 409 `idless_files_present` (a live file without parquet field ids) fails the flush permanently. A 403 on the alter — the credential may not alter the table, which is every new column (and every refused widening) under an append-only table token — **holds** the flush: nothing is uploaded, the offsets are not committed, consumption is paused on every assigned partition while the loop keeps polling, and the same flush is retried every 30 s after re-reading the table (through the handle already resolved, with one metadata-only read: no totals scan per attempt). Until every change it was held for is live, each attempt holds again whatever its own ALTER answered — a 5xx on the retry never falls back to dropping the column. The error line names the table, the columns with their types and the server's refusal; `millpond_flush_held{reason="hoglake_schema_change_refused"}` is 1 while it lasts, each attempt counts `millpond_errors_total{type="hoglake_schema_change_refused"}`, and `millpond_consumer_lag` keeps being sampled from the first held offset. An operator applies the ALTER with a write credential; the next attempt finds the columns live, adds nothing and publishes the held batch whole, values included, then consumption resumes. A 401 on the alter fails the flush as itself. See [Deferred column stats](#deferred-column-stats). Name matching is exact — hoglake identifiers are case-sensitive, unlike DuckDB's case-insensitive resolution.
- **Object-prefix tables.** A table whose files must sit under `team_id=<v>/` is written by pyhoglake's placement; the sink skips and counts the partition groups whose `team_id` names no prefix — null, negative, non-canonical (`millpond_records_skipped_total{reason="unplaceable_object_prefix_value"}`), and rebuilds a refused flush once. See [Object-prefix tables](#object-prefix-tables).
- **Dropped payload keys.** Three classes of column name are dropped per column rather than sent, each counted on `millpond_records_skipped_total{reason="unsafe_field_name"}`, so one poison producer key cannot wedge a partition: names the server reserves (the `_hog` prefix), names longer than the server's 128-character limit, and names outside millpond's shared `SAFE_IDENTIFIER` (`[a-zA-Z_][a-zA-Z0-9_]*`). That last gate is millpond's, not hoglake's: **hyphenated keys like `utm-source` are dropped even though the hoglake server would accept them**, because `SAFE_IDENTIFIER` is shared with the DuckLake backend, where such a name has to be quoted into generated SQL. Rename the key upstream if you need it. (Reserved-name collisions are narrower here than on DuckLake: only `_inserted_at` is reserved. `year`/`month`/`day`/`hour` are ordinary columns for hoglake, which partitions by catalog transforms rather than Hive directories.)
- **Metrics.** All existing counters work unchanged, plus seven hoglake-only series: `millpond_hoglake_files_written_total` (parquet files registered per commit — with partitioned fanout, the compaction-debt feed rate), `millpond_flush_files` (a histogram of the same count, so the fanout per flush can be graphed and alerted on rather than read out of a snapshot message — buckets double from 1 to 2048), `millpond_flush_file_rows` (a histogram of the rows in each of those objects, one observation per object, which is what distinguishes a flush that wrote 200 full objects from one that wrote 200 objects holding 20 rows each), `millpond_hoglake_commit_replays_total{outcome}` (commits resolved from the server's receipt instead of publishing; non-zero is a duplicate that did not happen, a rising rate means pods are dying mid-flush), `millpond_hoglake_orphaned_files_total` (uploads never registered — unreclaimed storage), and the two **phase histograms** `millpond_hoglake_prepare_seconds{result}` and `millpond_hoglake_commit_seconds`: the wall seconds of one `prepare_append_tables` (pyhoglake's pre-flight, the variant encode, the parquet encode of every partition group and the uploads), observed per attempt as `result="ok"` (returned) or `"failed"` (raised, timed to the exception) so that summed over `result` it covers the same attempts `millpond_variant_encode_seconds` does and the difference of the two `_sum`s is the pre-flight plus parquet write plus uploads; and of one `commit_prepared` the server answered 200 (success only — a replayed send that lands is observed, a refusal is not). What is left of `millpond_flush_duration_seconds` after both is millpond's local work and the retry loop's backoff, **plus** every commit send that did not land; and a flush that exhausted its retries is in `prepare_seconds{result="failed"}` and never in the whole-write histogram. The full semantics, including the bucket choices, are on the two metrics in `millpond/metrics.py`. `millpond_errors_total{type="hoglake_commit_contention"}` labels OCC 409s the way `ducklake_commit_contention` does for DuckLake; the DuckLake label is now gated by destination so a hoglake pod can never raise it. A table with variant columns adds the series under [VARIANT columns](#variant-columns), and every hoglake pod exports the variant codec counters and `millpond_variant_codec_info` whether or not its table has one.

#### Deferred column stats

With `HOGLAKE_DEFERRED_STATS=true` (the default) pyhoglake leaves `column_stats` out of every file registration. The server registers each file `stats_state='pending'` and its hydrator reads the footer later, outside the commit lock.

**Requires a hoglake server at 1.4.6 or later.** Older servers refuse `add_column` and `rename_column` while any file is still pending, and the sink treats that refusal as permanent (below), so every new column would crash-loop the pods until the hydrator caught up. The pyhoglake floor cannot check this: the narrowing is a server change, and the client has no server-version check. Set `HOGLAKE_DEFERRED_STATS=false` against an older server.

- **Why on by default.** Without deferral the server inserts each file's per-column stats rows while it holds the per-catalog commit lock. On a wide, heavily partitioned flush (hundreds of files, dozens of columns each) those rows are most of the commit's time under the lock, and every other writer to the catalog waits behind it. Deferral moves that work out of the lock. In return each file also gets the hydrator's field-id check, which a file registered with inline stats never gets.
- **Readers.** A file has no column bounds until the hydrator has swept it. How long that takes is the hydrator's interval (`HOGLAKE_HYDRATOR_INTERVAL_MS` on the server). Until then scans cannot prune the file on column bounds.
- **Small files never get stats rows.** The hydrator writes stats rows only for files at or over its size floor (`HOGLAKE_HYDRATOR_MIN_FILE_BYTES`, 1 MiB by default). A smaller file still has its footer read and its field ids verified, then goes `provided` with no stats rows, so it has no bounds until compaction rewrites it.
- **DDL is not blocked by pending files.** A hoglake 1.4.6+ server refuses `add_column` and `rename_column` with 409 `idless_files_present` only while the table holds a live file PROVEN to lack parquet field ids, because a column that binds by name could adopt another column's values. Pending or failed hydration does not count, and every pyhoglake writer stamps field ids, so deferral never causes it; another writer's id-less file can, as can a server older than 1.4.6. millpond does not degrade on this refusal. It never drops the column and publishes the rest, because that would commit the Kafka offsets over values that were never written. Retrying does not clear it until the file is rewritten by compaction or its table is retired, so the flush fails on the first refusal: logged at error with the server's detail, offsets not committed, no `final` flush of the refused batch, and the pod exits. Every restart is refused the same way until the file is dealt with. The signal is the pod's restarts and that error line; `millpond_errors_total{type="hoglake_idless_files_present"}` is incremented too, but a pod that exits within seconds is rarely scraped in time.
- **Remediation.** The server's detail names the count of id-less live files. Find them with the hoglake files listing for the table (a file whose hydration recorded missing field ids), then compact or rewrite them, or retire the table. Then restart the pods; they re-consume from the last committed offsets.
- **Rollback.** Set `HOGLAKE_DEFERRED_STATS=false`. New files ship their stats inline. Files already registered `pending` stay pending until the hydrator sweeps them.
- **Object-prefix tables are different.** None of the above applies to a table with `object_prefix_field` set: pyhoglake registers such a file `provided` at commit whether or not stats are deferred — every stat at or over 1 MiB, the prefix field's alone below — so there is no pending window, no hydrator dependency and no mount or compaction delay. See [Object-prefix tables](#object-prefix-tables).

#### VARIANT columns

A hoglake table may declare a column `variant` with a shredding declaration in its `type_params` (pyhoglake README, "variant columns: declaring a shredded layout"). millpond writes into such a column from the **same-named** source field, as a Variant value in the declared layout, and that is the whole feature: no companion column, no `_sv` suffix, no string copy, and no millpond setting that names the columns.

**The table is pre-created, not grown.** A setup script (pyhoglake, operator token; not part of millpond) creates it with the variant columns and their declarations, the partition spec and the sort order; millpond resolves it and reconciles the specs exactly as it does for any existing table. millpond never creates a variant column: a payload key the table lacks is still added as a string (or the `MILLPOND_TYPED_COLUMNS` type), whatever its name suggests, and a declaration cannot be altered once the column exists — a different layout is a new column. For the whales table that means `properties`, `person_properties` and `group0_properties` .. `group4_properties` are `variant`, with `identity(team_id), month(timestamp)` and a `timestamp` sort declared on the table and matched by `HOGLAKE_PARTITION_BY=team_id,month(timestamp)` / `MILLPOND_SORT_BY=timestamp` in the pod's config. `tests/hoglake_stack/variant_table.py` is that script's shape, as the integration and e2e suites use it.

**The write path.** The arrow converter produces `properties` as a string column holding JSON text (an events_json message carries it that way). Against a live variant column the sink does not parse it: the target schema is built with `columns_to_arrow_schema(columns, variant="json")`, so the column is `pa.json_()`, and `.cast(target)` retypes string → json without copying (same buffers). pyhoglake's `prepare_append_tables` then encodes each partition group's text into the column's layout (`write_part`) before the first upload, so an invalid row orphans nothing. A string batch column against a live variant column is the expected shape — no promotion, no rewrite, no warning, no `errors_total`. A batch column that is not text at all (a producer that sent a bare number, boolean, object or list for every row, which the converter infers as int64/bool/struct/list) is serialized to JSON text first, so `5` is the JSON value 5 and an object is an object. An empty string is SQL NULL, not an invalid row (the retype shares the text buffers; only the validity bitmap is new). For the columns the sink names as live variant columns (`HoglakeSink.json_text_columns`, read by main.py before every conversion) the converter serializes **every non-string value** as JSON text (`arrow_converter.json_text`: `true`, `2.0` with its point, a bare number as itself), so those columns leave the converter string-typed on every poll — an all-bool poll and a JSON-text poll concatenate, and a bool decodes as the Variant true. Every other column keeps the `str()` form it always had (a mixed bool/string column is `True` on DuckLake and on hoglake string columns). The sink knows its variant columns **before the first conversion**: when its cached shape is empty (before the first write, or after a `reset_caches()` whose retry replayed a prepared payload) or past its TTL, `json_text_columns()` resolves the destination read-only — namespace and table GET plus one `info()`, into the same cache the write path uses; no create, no DDL — and a missing table is an empty set. The sink keeps the variant column names of the last shape it read across `reset_caches()`, and a variant declaration is immutable, so once anything has been read a failed refresh (a catalog blip during a TTL re-read or after a reset) is **not** fatal: one short attempt (a kept table handle, one `info(totals=False)` GET on its own client at a 5 s request timeout), then the last-known answer, a rate-limited warning, `millpond_errors_total{type="hoglake_shape_peek"}`, and no further read attempt for 60 s (or until the write path adopts a shape), leaving the outage to the write path's retry ladder. The table handle itself is resolved once per process — `Namespace.table()` is the server's totals-scanning GET, so that one runs under the write timeout (clamped so two attempts stay inside 60% of the liveness budget), as the sink's own resolve always has. Only a pod that has never read anything — its first conversion — has no safe answer: there the resolve is retried twice under the write timeout and then raises a permanent `HoglakeSinkError`; the consume loop exits with nothing buffered and the poll replays on restart. A missing table is an empty set, remembered for a TTL. Floats: a float value for a variant column is written as `2.0`, never `2`, so a declared `double` leaf is typed rather than falling back; `NaN`/`Infinity` are written as those literals and refused by the encoder as `non_finite_number` (counted, SQL NULL under `null`). A source field absent from the batch is null-filled, every row SQL NULL. The encoder's rules (what is an integer, a double, a Variant null; key case-sensitivity; the 128-level nesting bound) are pyhoglake's, listed as D1–D19 in its README.

**Invalid rows** (`MILLPOND_HOGLAKE_VARIANT_ON_INVALID`). Text that is not JSON, a duplicate key, `NaN`/`Infinity`, an integer of more than 38 digits, a lone surrogate, nesting deeper than 128: under `null` (the default, millrace's posture) the row lands with SQL NULL in that column and every other column intact, and is counted; under `raise` pyhoglake raises `VariantEncodingError` naming the column, the row in its group and the path, before anything is uploaded, and the sink treats it as permanent — the pod crashes on the batch and the partition stays where it is until the record ages out of the topic. A **NOT NULL** variant column is refused at resolve under **either** policy, every attempt, until the column is made nullable: millpond writes SQL NULL into a column the batch does not carry (an absent key, a JSON null), so under `null` pyhoglake refuses the policy outright and under `raise` it raises `sql_null_in_not_null` on the first such batch, forever — a wedge whose cause is the table's constraint, not a record. millpond refuses before claiming the table, before any encode or upload, with the constraint named. The JSON text `null` is a Variant null, not an invalid row; an absent key is SQL NULL.

**Codec.** pyhoglake encodes with the Rust `pyhoglake-variant-codec` when it is importable (`PYHOGLAKE_VARIANT_CODEC=auto`, the default) and with its Python encoder otherwise; millpond pins the `variant-codec` extra, the Dockerfile asserts the wheel is in the final image for both platforms, the sink refuses to resolve a table with a variant column when the process resolved to Python (`MILLPOND_ALLOW_PYTHON_VARIANT_CODEC`), and the codec in use is logged at startup and exported as `millpond_variant_codec_info{backend}`. `PYHOGLAKE_VARIANT_CODEC` and `PYHOGLAKE_VARIANT_SHADOW` are pyhoglake's and are read at import. The encode runs on the flush thread inside `prepare_append_tables`, between the partition split and the uploads, so it is flush-pause time, and it dominates it. **Measured on the whales shape** — ~13.8 KB/row (`properties` ~9.6 KB, `person_properties` ~4 KB), seven variant columns, the 16-leaf `properties` declaration, zstd-3, one thread, Apple M4 Pro: the Rust codec encodes at **~27 µs/row**, the Python encoder at **~172 µs/row**, 6–10x. Production runs on Graviton (arm64), estimated 1.8–2.5x slower per core than the M4, so **~50–65 µs/row native and ~310–430 µs/row Python** there. For the production flush — 2 GiB of Arrow / 120 s, ~155k rows, ~532 (team, month) groups, 128 partitions unsalted — that is roughly 4–10 s of encode per attempt native on the laptop and 10–25 s on prod, against 50–85 s and several minutes for Python; and since a `ddl_since_read_snapshot` refusal rebuilds the flush, the cost is per attempt (which is why the retry deadline reserves the measured prepare time, above). Per pod, with the converter and uploads included, the estimate is **~3.4–3.7k rec/s native and ~1.5–1.9k Python**; whales produce ~37.6k rec/s on average and 56k at p95. On top of the per-row cost pyhoglake 1.4.8 spends a fixed ~6–7 ms per partition group with seven variant columns (~3.5 s of a 532-group flush); that overhead is being removed in pyhoglake separately and nothing here depends on it. **Memory.** The encode builds each group's shredded storage in full before the parquet write, so for the duration of a group's `write_part` about **+1.1x the group's Arrow size** is alive beside it (measured +603 MiB over a 540 MiB group, +1,762 MiB over 1,316 MiB of input). It is per group, so a flush split over ~532 groups pays it a few MiB at a time — but the groups are skewed and the worst case is one group that is most of the flush. A hot 2 GiB flush therefore peaks at roughly **8.5–9 GiB** of RSS (three Arrow-sized copies, the parquet, and 1.1x the largest group), which is what the 32 GiB whales pods are sized for.

**Compaction.** The server compacts a table with variant columns only with `HOGLAKE_COMPACTION_VARIANT=true` (default false; `HOGLAKE_COMPACTION_VARIANT_CATALOGS` narrows it), copying each column's storage into the declared layout. Without it the table's small files are never rolled up. Files millpond writes are in pyhoglake's layout, which is what the server's copy is pinned to; a layout refusal counts on the server's `hoglake_compaction_variant_layout_mismatch_total`, which the integration suite asserts stays at zero. A variant column registers no column stats (the server refuses them), so pruning on it is never available; the other columns' stats are unaffected.

**Metrics**, from pyhoglake's `VariantReport`, named as millrace names the same counts (one dashboard reads both). The row counts are booked **once per published flush**, at the commit (a commit refused as `ddl_since_read_snapshot` is rebuilt and re-encoded, and booking per prepare counted the rows twice); the encode cost and the codec counters are booked **per prepare**, because an attempt really spent them:

| Series | Labels | What it counts |
|---|---|---|
| `millpond_variant_rows_total` | `outcome` = `encoded` \| `sql_null` \| `invalid` | **Column-rows**, summed over every variant column of the flush (seven variant columns book seven per row; pyhoglake reports one total per prepare, not per column). `sql_null` is a source that was SQL NULL (absent key, or a column no batch carries); `invalid` landed as SQL NULL under `null`. |
| `millpond_variant_invalid_total` | `reason` | Column-rows the encoder refused, by its closed vocabulary (`invalid_json`, `duplicate_key`, `non_finite_number`, `integer_out_of_range`, `invalid_unicode`, `nesting_too_deep`, …). Under `raise` nothing is booked: the flush failed. |
| `millpond_variant_values_total` | `column`, `path`, `outcome` = `typed` \| `fallback` \| `variant_null` | Per declared shredding path: values that went to the path's `typed_value`, values kept in `value` because their type did not match the declaration (`fallback` — a rising share means the immutable declaration is wrong for the data), and present JSON nulls. Paths are the declaration's (at most 1000 per column, fixed for the column's life), never payload keys. |
| `millpond_variant_encode_seconds` | `backend` = `native` \| `python` \| `unknown` | Histogram, one observation per **prepare** (a rebuild observes again): wall seconds pyhoglake spent in the encoder across all groups and columns — the encode's own share of the flush pause, apart from the parquet write and the uploads. Buckets run to the 480 s liveness deadline. `millpond_hoglake_prepare_seconds` (summed over `result`) is the whole `prepare_append_tables` of the same attempts; see the hoglake **Metrics** bullet above. |
| `millpond_variant_codec_fallback_total` | `reason` | Transitional: encode calls whose native result was not used and Python re-encoded (`mismatch`, `type`, `panic`, `shadow_mismatch`). Correct output either way; nonzero is a codec bug report for hoglake. Per process, mirrored from pyhoglake's counters after every prepare; every label at 0 from the first scrape. |
| `millpond_variant_codec_routed_to_python_total` | `op` = `encode` \| `decode`, `reason` | **The silent-Python signal.** Calls `PYHOGLAKE_VARIANT_CODEC=auto` gave the Python codec without a fallback: `encode` for `unavailable` (no wheel), `plan` (a declaration the Rust codec does not take) or `not_utf8`; `decode` for `unavailable` or `storage`. The process-level `backend` label stays `native` while these count. Alert on a nonzero rate. |
| `millpond_variant_codec_decode_fallback_total` | `reason` | Transitional: storage reads (pyhoglake checks every Rust-encoded chunk before using it) where the Python codec's verdict replaced the Rust codec's (`mismatch`, `panic`). |
| `millpond_variant_shadow_calls_total`, `millpond_variant_shadow_rows_total`, `millpond_variant_shadow_seconds_total` | — | What `PYHOGLAKE_VARIANT_SHADOW` compared and what it cost (seconds not in `encode_seconds`). |
| `millpond_variant_codec_recursion_bound_rows_total` | — | Invalid rows nested past a JSON parser's recursion bound, whose verdict is the Python codec's. |
| `millpond_variant_codec_info` | `backend` | Gauge, 1 for the codec this process encodes with. `sum by (backend)` is the fleet's codec census. |

Each prepare with invalid rows also logs one warning naming one such row an operator can find: the column, reason and path, the Kafka offset range(s) of the flush, and — where the batch carries a `uuid` column — the uuid and partition values of the row (located by re-encoding the reported row index in each candidate group; pyhoglake reports the index within a group, not which group).

**Rollout and rollback.** Deploy an image with pyhoglake ≥ 1.4.8 (this one) before the table gains a variant column: an older client refuses a variant destination outright (`UnsupportedTypeError` building the schema), so a pod rolled back past it crash-loops on the first flush after the column exists. Enable `HOGLAKE_COMPACTION_VARIANT` on the server for the catalog before writing. There is no kill switch short of pointing the pipeline at a table without the column: the sink writes what the table declares.

#### Object-prefix tables

A hoglake table may name a top-level integer column as its **object-prefix field** (`set_object_prefix_field`, operator-only; server README "Object-prefix layout"). Every data file of such a table must then sit under `<data_path>/data/<ns>/<table>/<field>=<value>/`, value the file's identity partition value for that field, and the file's own footer stats must prove every row holds it — so one IAM statement on `team_id=<v>/` grants exactly one team's objects. The server refuses anything else at commit with 422 `object_prefix_violation`. For the whales table the field is `team_id`, over the `identity(team_id), month(timestamp)` spec of the section above.

**pyhoglake places the files** (≥ 1.4.9, the pin): `Table.prepare_append_tables` (what the sink calls) puts each group's file under its value's prefix as `<prefix><idempotency_key>/<uuid>-<i>.parquet`, proves the value on the footer before the upload, and registers the stats the layout needs. millpond computes nothing about the path; it hands pyhoglake the same partition groups as before, minus the ones below. A table without the option is written exactly as before.

**The table is pre-created with the option**, by the same setup script as the variant columns: the option is set only on an **empty** table whose spec has exactly one identity field on the column, once, with no unset. millpond resolves the table and, on every adopt of its shape (first resolve, every alter receipt, every TTL re-read), checks that the field is a live integer column with a single identity field in the live spec and that `HOGLAKE_PARTITION_BY` carries that same `identity(<field>)`. A config without it stops the pod before any spec alter is built: the server refuses a spec that drops the field, and millpond never asks for one. The ordinary reconciliation then runs as for any table; on an object-prefix table it can only ever match or stop, never declare (the live spec is never empty).

**Rows whose prefix value cannot be placed are skipped, not written** (`millpond_records_skipped_total{reason="unplaceable_object_prefix_value"}`). A value names a prefix only when it is the canonical decimal of the column's type in its non-negative range — `pyhoglake.object_prefix.parse_value`, the same predicate pyhoglake refuses a group on — so a null `team_id` (Iceberg's own null partition; a shape the events_json topic really carries), a negative one (a producer bug), a non-canonical or out-of-range one all fail it. pyhoglake would refuse such a group permanently before any upload and the batch would wedge its partition on the row, so the sink decides it instead, **per partition group after the fanout** (one string parse per group, no row copied; a row-level filter would rebuild a 2 GiB whale flush to lose a handful of rows): the offending groups are left out of the prepare, the commit message and `records_written_total`, and the rest of the flush publishes. The skipped rows are booked **once per published flush**, at the commit or the receipt — a rebuild re-skips the same groups and must not count them twice — together with one warning naming the distinct bad values (at most ten) and the count. A flush whose every group is unplaceable publishes nothing, books its rows at once and is not an error. The rows **are lost** and the offsets commit over them, the same contract as `unsafe_field_name`: a bad row is a counted skip, never a stuck partition. On a table without the option every such value keeps its own Iceberg partition and lands as before.

**Stats under deferral.** With `HOGLAKE_DEFERRED_STATS=true` (the default) on such a table, pyhoglake never registers a file `pending`. A file of 1 MiB or more (`pyhoglake.DEFAULT_FOOTER_STATS_MIN_BYTES`, the server's own `HOGLAKE_HYDRATOR_MIN_FILE_BYTES` default; millpond passes no other value) registers every stat; a smaller one registers the prefix field's alone, which is the proof the commit needs. Either file is `provided` at commit: mountable and compactable at once, with no hydrator pass, which is what keeps a per-team mount from waiting on hydrator throughput. The small file has no stats for its other columns until compaction rewrites it — exactly what the hydrator's size floor would have left it with. `HOGLAKE_DEFERRED_STATS=false` ships every stat inline as on any table. The snapshot message still says `stats=deferred`: the token names the configuration, not the registration shape.

**Errors.** A commit refused as `object_prefix_violation` is a *re-prepare* refusal like `ddl_since_read_snapshot`: zero rows written, and the payload can never be accepted because its paths are frozen in it. The one case a rebuild fixes is the sink having read the table before the option was set on it (the setup script racing the first flush), so the sink abandons the payload (its uploads are orphans, `millpond_hoglake_orphaned_files_total{reason="object_prefix_violation"}`), drops its cached shape, and raises a retryable error **once per flush**; main.py's retry loop re-resolves and rebuilds, pyhoglake now places the files, and the commit lands. A second refusal of the same flush is permanent — the layout the client writes is not the one the server checks, and every further attempt would orphan another fanout — and the pod exits with the server's detail in the message. In practice the race surfaces as `ddl_since_read_snapshot` first (the option is DDL inside the conflict window) and is rebuilt the same way. pyhoglake's own pre-upload refusal of an unplaceable group (a `ValidationError` naming the table and field) is permanent on the first attempt, as every 422 is.

**Orphans.** One flush's files now sit in as many `<field>=<value>/<idempotency_key>/` directories as the flush had teams, not one. Nothing changes for the operator who follows the warning line (delete the named objects, never a prefix), but a runbook that treated `<table root>/<idempotency_key>/` as the one place a flush's objects could be would find none of them.

**Tests.** `tests/hoglake_stack/variant_table.py` pre-creates the table with the option; the integration suite (`TestObjectPrefix*Live`) and `tests/e2e/test_hoglake_variant_e2e.py` run under the production default of deferred stats and assert the placement, the `provided` state, the prefix-only stats, the per-group skip of null and negative values through the real prepare, the one-rebuild-then-permanent classification and that the server's compaction takes the deferred files.

### Optional record handling

See [Record Handling](#record-handling) for context. All variables below are optional; unset means the corresponding stage is disabled.

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `MILLPOND_FILTER_KEEP_FIELD_NAME` | no | | Column name to check against the allowlist. Must be set with `MILLPOND_FILTER_VALUES`. Validated as a safe identifier. |
| `MILLPOND_FILTER_VALUES` | no | | Comma-separated allowed values. Auto-detected as int if every token parses as an integer, string otherwise. Required when the keep field name is set. |
| `MILLPOND_FILTER_DROP_FIELD_NAME` | no | | Column name for the denylist filter. Must be set with `MILLPOND_FILTER_DROP_VALUES`. May be combined with the keep-filter (keep ∩ ¬drop). Validated as a safe identifier. |
| `MILLPOND_FILTER_DROP_VALUES` | no | | Comma-separated denied values; same int/string auto-detection. Required when the drop field name is set. |
| `MILLPOND_INCLUDE_VALUES_URL` | no | | HTTP endpoint returning a JSON array of allowlist values (see [Dynamic allowlist source](#dynamic-allowlist-source)). Requires the keep-filter to be configured. |
| `MILLPOND_INCLUDE_VALUES_MODE` | no | `shadow` | `shadow` (static authoritative, endpoint observed for diff metrics) or `authoritative` (polled set live). Only valid with the URL set. |
| `MILLPOND_INCLUDE_VALUES_POLL_INTERVAL_S` | no | `60` | Poll cadence, jittered ±10%. |
| `MILLPOND_INCLUDE_VALUES_REMOVAL_POLLS` | no | `5` | Consecutive successful polls a value must be absent before removal. `1` disables damping (warned at startup). |
| `MILLPOND_INCLUDE_VALUES_REQUEST_TIMEOUT_S` | no | `10` | Per-request HTTP timeout. |
| `MILLPOND_INCLUDE_VALUES_STARTUP_TIMEOUT_S` | no | `60` | Authoritative mode: how long startup blocks for the first successful poll before failing the pod. |
| `MILLPOND_INCLUDE_VALUES_AUTH_HEADER_NAME` | no | | Header name sent with each poll (e.g. an internal-secret header). Must be set together with the token. Redirects are refused so the header can't leak cross-host. |
| `MILLPOND_INCLUDE_VALUES_AUTH_TOKEN` | no | | Header value. Must be set together with the header name. |
| `MILLPOND_SORT_BY` | no | | Comma-separated column names; the batch is sorted ascending by these in tuple order before each write. Missing fields cause the sort to be skipped (records still flow). |
| `MILLPOND_TYPED_COLUMNS` | no | | Comma-separated `column:type` pairs pinning columns to a target type before write (types: `timestamptz`, `bigint`, `double`, `boolean`, `varchar`, `uuid`). Works on both destinations — no type in the list is destination-restricted. Needed when writing into a table whose columns are already typed and JSON inference would diverge (date-times → `VARCHAR` vs `TIMESTAMPTZ`; all-null `project_id` → `VARCHAR` vs `BIGINT`; UUID strings → `VARCHAR` vs hoglake `uuid` / DuckDB `UUID`). Column names validated as safe identifiers; types validated against the allowlist. |
| `MILLPOND_COLUMN_DEFAULTS` | no | | Comma-separated `column=value` pairs: an absent key or JSON `null` in that column is written as the value instead of SQL NULL (a producer that omits a field to mean its default). Each column must be pinned in `MILLPOND_TYPED_COLUMNS`; the value is parsed as that type at startup. No `uuid` columns. See "Column defaults" under column type coercion. |
| `MILLPOND_VARIANT_COLUMNS` | no | | DuckLake destination only (rejected at startup with `hoglake`, whose variant columns are the table's declaration — see [VARIANT columns](#variant-columns)). Comma-separated source column names to dual-write as DuckLake `VARIANT` companions (`properties` → `properties_variant`). Original string columns are kept. Malformed JSON nulls only the VARIANT side. Column names validated as safe identifiers; names ending in `_variant` are rejected (list the source, not the derived column). |

### Writer recovery ledger (optional, native Hoglake)

`MILLPOND_RECOVERY_STATE_PATH` enables the durable writer ledger in `millpond/recovery.py` for the native Hoglake destination. It is off by default so existing pipelines keep their at-least-once behavior until an operator chooses a durable location for the file. It requires `REPLICA_COUNT=1` because ownership fencing is destination-scoped; record filters are refused because a filtered row's copy cannot be proven per offset yet. The ledger is keyed by destination scope — catalog, table id, physical generation and source stream (Kafka cluster, topic name and topic incarnation id) — and every flush, committed interval, exclusion and checkpoint is scoped to it and to the source partition. A replacement table, a recreated topic or a different destination never inherits another scope's intervals or checkpoints.

The first milestone supports scale-through-zero handoffs. A new writer acquires a higher ownership generation for the scope and fences every old-generation ledger operation (flush start, commit, exclusion and checkpoint). It reconciles any open flush attempt against the destination before consuming: attempts are persisted as `preparing` before schema work, Parquet encoding or uploads, then transitioned to `uncertain` immediately before the catalog commit call. A hard stop while `preparing` cannot have a receipt and is aborted for a clean retry; an `uncertain` attempt is reconciled and is never converted into a safe abort by a local retry failure. Only a valid 200 from Hoglake's durable commit receipt lookup (`idempotent-append-v1`) proves a commit landed; a 404 is ambiguous (the request may be in flight or its receipt may have expired) and blocks replacement writers instead of aborting, and a malformed 200 response (non-object body, missing or wrong-typed `operation_id`/`snapshot_id`/`schema_version`, or a different `operation_id`) fails closed as unknown. Startup refuses recovery mode when the resolved catalog does not advertise `idempotent-append-v1`. Commit keys and receipts are bound to the recovery publication plan and the pinned table generation using canonical JSON plan encoding; reconciliation still accepts the legacy newline-delimited key for attempts written before the canonical encoding, so a reused receipt from a legacy filtered writer or a replacement table cannot credit current copies. A pinned write verifies the expected table generation before any create or alter and never recreates a dropped table or changes a replacement's metadata. A committed attempt credits only the exact copies planned for its row-preserving flush and records committed intervals only from proven published offsets; filtered, malformed, zero-row, skipped-group or otherwise unproven rows are never credited and fail closed. Object-prefix Hoglake tables are supported: every placement key is validated before the write and again against the actual grouped payload before each upload, and any null, negative, non-canonical or out-of-range key refuses the flush instead of letting the sink skip a row group. Failed attempts that never submitted a commit and attempts the server definitively refused are resolved as aborted; failures after submission with an uncertain outcome stay pending for receipt reconciliation. If an earlier retry of the same flush had an uncertain submission, a later definitive refusal does not abort that pending attempt. Write outcome flags reset before batch validation so a refused batch after a successful flush cannot inherit the previous flush's submitted flag.

Startup checkpoint seeding validates every assigned partition against the broker's `[low, high]` watermarks before seeking, persists the validated start/next positions, and explicitly records source-confirmed sparse ranges for offsets the broker skips and for tombstones the conversion ignores. Confirmed sparse spans from one poll are coalesced and written in one transaction, including when the destination table does not yet exist: before the first table bind they are persisted as coalesced durable bootstrap ranges keyed by destination and stream identity, bounded in rows rather than buffered as per-tombstone closures, and atomically attached to the destination scope when the table binds. A partition with a ledger checkpoint is validated, committed to that checkpoint when Kafka is behind it, and explicitly seeked to it, including when a stale Kafka offset is below the retained range but the ledger checkpoint is seekable. A partition with no ledger checkpoint refuses any existing Kafka committed offset, including before the first table bind, so a new destination never inherits another incarnation's group offsets. A fresh partition with neither is explicitly seeked to the broker's low watermark under the earliest policy; starting from latest is refused, and with the ledger enabled librdkafka's automatic offset reset is set to `error` and any runtime Kafka position error or backwards delivery stops the process instead of letting a partition stall.

A checkpoint advances only over a contiguous prefix of delivered offsets with a durable outcome for every expected copy — committed, already handled by a durable committed publication of the same stable copy identity, outside the sink's selection, excluded by a verified sealed deletion/permanent team block, or rejected for a missing/invalid team id — plus explicitly source-confirmed sparse ranges. Deterministic `topic:partition:offset` copy proofs are stored as compact merged ranges; other copy-granularity proofs are stored per stable copy identity and survive interval merging while referenced by a retained outcome. Committed-copy references require canonical non-negative decimal offsets within SQLite's signed 64-bit range. Proofs below the checkpoint are pruned unless a retained outcome still references them, and a replay whose proof was pruned is refused rather than credited. Sparse ranges are stored as coalesced spans rather than expanded offsets. Once a destination table is bound, a partition that delivers only tombstones still advances and commits its confirmed sparse prefix; before the table binds, sparse-only progress stays in bootstrap evidence and the Kafka offset is not committed. A later offset never implies coverage of a gap, and expired exclusions stop advancement until a fresh verified seal replaces them. Temporary `SealedSelection`s require explicit sealed copy identities, a non-negative source-clock cutoff, a finite replay expiry and an explicit `source_clock_present` marker. Rows excluded before publication are verified against that selection and recorded by offset and copy identity even when no catalog append occurs. Deliveries are written in batches per flush (not one SQLite transaction per message), committed intervals are merged from proven positions, and resolved rows below a checkpoint are pruned while non-expired exclusions remain until their replay expiry. The row-conversion/source-clock layer owns extracting copy identities and clocks and feeding them to `record_verified_exclusion`. The writer loop does not call the ledger's selection or exclusion methods yet, so enabling the ledger today provides fencing, reconciliation and checkpoint recovery, not live deletion or team-block processing; those outcomes remain ledger API groundwork until a caller is wired.

**Upgrading an existing staged writer.** A staged writer that has already committed Kafka offsets cannot simply enable the ledger: its new ledger has no checkpoint, so startup refuses to reuse the same group, and a fresh group starts at the retention floor where older staged key formats may not match and expired source receipts hold. There is no automatic in-place migration. To preserve existing progress, stop the old writer after a clean drain and record its final committed offsets. Open the ledger for the existing table and stream identity with `RecoveryController.open`, call `initialize_checkpoint(topic, partition, start_offset=committed_offset)` for each assigned partition, and close it. Start the upgraded writer with the same group; startup verifies those checkpoints against the broker bounds and refuses if retention moved past them. This is an operator-verified cutover: the ledger does not infer old progress or accept a legacy key as proof. Without it, use a new destination table generation and a fresh group so the old table remains intact and retained records are processed into the new table rather than replayed into the old one.

Known gaps for this milestone: live handoffs still need the catalog to validate the ownership generation atomically at commit; the row-conversion layer must supply per-row copy identities and conversion/filter outcomes (the current main loop records one default copy per offset and rejects any skipped/filtered conversion); the writer loop does not yet call the verified selection/exclusion APIs; staging/publication separation and physical erasure are outside this module; and the ledger path must be backed by durable storage suitable for a single active writer.

### Log export (optional)

Application logs go to stdout; setting `POSTHOG_PROJECT_TOKEN` additionally exports them to PostHog Logs via OTLP/HTTP.

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `POSTHOG_PROJECT_TOKEN` | no | | Enables the OTLP export when set. No `MILLPOND_` prefix — it's the PostHog-wide secret name. |
| `POSTHOG_LOGS_ENDPOINT` | no | `https://us.i.posthog.com/i/v1/logs` | Override for EU or self-hosted PostHog |
| `MILLPOND_SERVICE_NAMESPACE` | no | `millpond` | OTLP `service.namespace` resource attribute |
| `MILLPOND_SERVICE_INSTANCE_ID` | no | | OTLP `service.instance.id` — typically the chart's consumer key (e.g. `events`) |
| `MILLPOND_SERVICE_VERSION` | no | package version | OTLP `service.version` override (e.g. the image digest) |

## Releases

Every merge to `main` automatically:
1. Bumps the patch version (`v0.0.1` → `v0.0.2`)
2. Builds and pushes a Docker image to `ghcr.io/posthog/millpond:<tag>`
3. Creates a GitHub release with changelog

Images: `ghcr.io/posthog/millpond:v0.0.X` or `ghcr.io/posthog/millpond:latest`

A manual `promote-to-prod` workflow retags a chosen release (default: latest) as `ghcr.io/posthog/millpond:prod`.

## Deployment

```bash
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/pdb.yaml
kubectl apply -f k8s/statefulset.yaml
```

Partition count is discovered at startup via `admin.list_topics(topic=cfg.topic, timeout=30)` (an `AdminClient`, not the consumer instance). Each pod computes its partition assignment from its ordinal:

```python
my_partitions = [p for p in range(partition_count) if p % replica_count == ordinal]
```

Before assigning, the consumer recovers committed offsets that have fallen below the broker's log-start-offset: stale offsets are re-committed to the `KAFKA_AUTO_OFFSET_RESET` target, and lag/offset gauges are seeded for every assigned partition — so quiet partitions don't report `offset_out_of_range` and inflated `millpond_consumer_lag` across restarts.

### Updating

Rolling updates are a poor fit — pods with different `REPLICA_COUNT` values cause double-assignment or gaps. Since Kafka is the durable buffer:

1. **Canary**: Deploy one pod with the new version, verify metrics
2. **Graceful shutdown**: Scale to 0 (pods flush and commit)
3. **Full redeploy**: Update image/config, scale back up from committed offsets

Downtime = drain time + startup time (~2-3 min). Kafka buffers trivially.

**Never `kubectl scale` without updating `REPLICA_COUNT`.** Use Helm to manage both atomically.

## Partitioning

Set `DUCKLAKE_PARTITION_BY` to enable Hive-style partitioning on S3. Files are written into `key=value/` directories (e.g. `year=2026/month=3/day=23/hour=21/*.parquet`), enabling S3 prefix filtering, bulk lifecycle rules, and partition discovery by external tools.

```bash
DUCKLAKE_PARTITION_BY="year(_inserted_at),month(_inserted_at),day(_inserted_at),hour(_inserted_at)"
```

Partition on `_inserted_at` (always a real TIMESTAMP), not source `timestamp` fields (typically VARCHAR). Applied via `ALTER TABLE SET PARTITIONED BY` on first write — idempotent, safe for multiple pods and restarts. If added to an existing unpartitioned table, new files get HSP layout while old files remain flat; DuckLake queries both transparently via metadata.

For the hoglake destination, set `HOGLAKE_PARTITION_BY` instead (same expression style, restricted to hoglake's transform vocabulary — see the [Hoglake config](#hoglake)). Partition tuples are computed client-side by pyhoglake under the table's live spec; the batch fans out into one parquet file per tuple, registered in one atomic commit, and each file carries its `partition_values`. The temporal transforms are Iceberg-semantics epoch-relative ints, not Hive `key=value` directories.

## Object Sizing

S3 throughput scales with object size — small objects (<1MB) waste per-request overhead, while larger objects (128MB+) maximize GET/PUT throughput. Millpond flushes are triggered by whichever comes first: `FLUSH_SIZE` (Arrow bytes in memory) or `FLUSH_INTERVAL_MS` (wall clock). The resulting Parquet file is typically **3-4x smaller** than the Arrow representation due to columnar encoding and compression.

At steady state with moderate volume, most flushes are **time-triggered** — the interval expires before the size ceiling is hit. Object size is therefore driven by: `(msgs/s per pod) × (bytes/msg as Parquet) × (flush interval)`.

### Sizing by volume

Assuming ~366 bytes/row in Parquet (7-column event schema), 512 partitions, 8 replicas (64 partitions/pod):

| Per-partition msg/s | Total msg/s | Per-pod msg/s | Parquet/file @60s | Parquet/file @90s | Memory/pod @90s |
|---|---|---|---|---|---|
| 500 | 256K | 32K | ~11MB | ~17MB | 512Mi |
| 1K | 512K | 64K | ~23MB | ~34MB | 512Mi |
| 2K | 1M | 128K | ~45MB | ~68MB | 512Mi |
| 4K | 2M | 256K | ~90MB | ~135MB | 640Mi |
| 9.5K (peak) | 4.9M | 608K | ~213MB | ~320MB | 1Gi |

### Recommended settings for ~128MB target objects

For a pipeline averaging 4K msg/s per partition with 512 partitions and 8 replicas:

```yaml
FLUSH_SIZE: "1073741824"       # 1GB Arrow ceiling (safety valve for burst/catchup)
FLUSH_INTERVAL_MS: "90000"     # 90s — produces ~135MB Parquet at mean volume
```

Memory limit: 640Mi (90s × 256K msg/s × ~1KB Arrow/msg ≈ ~230MB Arrow + DuckDB + librdkafka overhead).

At peak (9.5K/partition), the size trigger fires at ~35s producing ~320MB objects — acceptable, and the pod stays within 1Gi.

### When to add a merge job

If your volume is low enough that time-triggered flushes produce <10MB objects, run periodic compaction. The `ducklake_maintenance.py compact` subcommand implements a tiered strategy: small files merge frequently into medium files, medium files merge less often into large files. Tier ranges, `target_file_size` save/restore semantics, and the `--threads` / `--memory-limit` knobs are documented in [`tools/README.md`](tools/README.md). This is an out-of-band maintenance operation, not part of the hot path.

See the [sizing calculator](https://posthog.github.io/millpond/sizing-calculator.html) for interactive estimates.

## Error Handling and Retries

The flush path has two failure points, each with its own retry policy:

| Operation | Attempts | Backoff between failures | On exhaustion |
|-----------|----------|--------------------------|---------------|
| Lake write (DuckLake) | 3 | 1s then 2s, each jittered upward by up to 25% (last attempt raises immediately) | Re-raise → pod crashes, K8s restarts, replays from last committed offset |
| Lake write (hoglake) | `HOGLAKE_MAX_RETRY_COUNT`, default 6 | 1s doubling, capped at 30s, jittered upward by up to 25%, floored by the server's `Retry-After` when it sends one | as above |
| Offset commit | 3 | 0.5s, 1s (last attempt raises immediately) | Re-raise → pod crashes, replays from last committed offset (duplicates bounded by one flush batch) |

The two write budgets differ because the backends do: DuckLake retries *internally* (`DUCKLAKE_MAX_RETRY_COUNT`, default 100) underneath millpond's three attempts, while pyhoglake issues one request and raises. Three attempts against a catalog whose backpressure signal is `503` + `Retry-After: 1` — an explicit "the commit queue is convoyed, ask again" — is a crash loop wearing a retry policy's clothes.

The *jitter* is shared by both, deliberately. It exists so a fleet of pods refused by one event does not wake in lockstep and re-form the convoy on every rung, and DuckLake pods contend for the same Postgres catalog commit lock, so they have the same problem. Scoping it to the hoglake path would mean two retry curves to keep in step for a spread of at most 25%: on DuckLake that is 3.75s of backoff across the ladder instead of 3s, well inside the liveness deadline, and it is clamped to the same 30s ceiling as everything else.

The hoglake sink also gets to *veto* a retry: a failure it classifies as permanent (422 validation, 410 expired, an unsupported type) re-raises immediately instead of burning the ladder on a request that cannot become valid by waiting. 408, 429, every 5xx, transport errors, and a commit conflict stay retryable.

Write failures are classified before counting: DuckLake catalog commit contention (retry-budget exhaustion, duplicate-key / serialization errors from Postgres) increments `errors_total{type="ducklake_commit_contention"}` — only on a DuckLake pod, since the match is on generic Postgres wording the hoglake control plane can produce too; hoglake OCC 409s increment `errors_total{type="hoglake_commit_contention"}`; an `add_column` refused because a live file has no field ids (permanent; the pod exits) increments `errors_total{type="hoglake_idless_files_present"}`; an alter the credential may not make (403; the flush is held, not failed) increments `errors_total{type="hoglake_schema_change_refused"}` per held attempt; everything else increments `errors_total{type="write_retry"}`. Commit failures increment `errors_total{type="offset_commit"}`. Transient vs persistent failures stay distinguishable in dashboards.

The write-retry loop catches `Exception` broadly to cover the backend's failure modes — `duckdb.Error` for DuckLake; `OSError` for S3; `KafkaException` for broker disconnects. Each retry invokes `sink.reset_caches()` to drop cached table/schema state so the next attempt re-checks the catalog (covers the case where another pod evolved the schema or recreated the table between attempts).

**Why crash after exhausting retries?** A persistent write failure means S3 or the catalog is down — continuing would just accumulate pending data in memory until OOM. A persistent commit failure means the Kafka coordinator is unreachable — the write already succeeded, but without committed offsets the next restart will replay the batch (at-least-once duplicates). In both cases, crashing lets K8s apply its restart backoff, and Kafka holds the data safely until the dependency recovers.

## Multiple Pipelines

Each topic→table mapping is a separate StatefulSet. The application doesn't change — just the env vars. Template with Helm:

```yaml
# values.yaml
pipelines:
  events:
    topic: clickhouse_events_json
    table: events
    partitions: 512
    replicas: 8
  sessions:
    topic: clickhouse_sessions_json
    table: sessions
    partitions: 64
    replicas: 4
  logs:
    topic: app_logs
    table: logs
    partitions: 128
    replicas: 8
```

One `range` over `pipelines` in the StatefulSet template produces N independent StatefulSets. Adding a pipeline is adding a block to `values.yaml` and running `helm upgrade`.

## AWS Credential Isolation

Millpond uses two separate AWS credential paths that must not interfere with each other:

| Component | Auth | Credential source |
|---|---|---|
| Kafka (MSK) | SASL/OAUTHBEARER | IRSA (standard AWS credential chain) |
| S3 (lake data files) | Static IAM keys | `DUCKDB_S3_*` |

The S3 path does not use the standard `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` env vars — those take precedence in the credential chain and would shadow the IRSA role used for Kafka authentication. Do not rename the `DUCKDB_S3_*` env vars to the standard AWS names.

DuckDB's [aws extension does not support IRSA](https://github.com/duckdb/duckdb-aws/issues/31) — it cannot perform the `AssumeRoleWithWebIdentity` token exchange that IRSA requires, hence the static keys.

## Operational Notes

### Periodic MSK IAM auth errors

When using MSK IAM authentication (SASL/OAUTHBEARER), you will see periodic bursts of `connection reset by peer` and `SASL OAUTHBEARER mechanism handshake failed` errors in the logs every ~48 minutes. These are **expected and harmless**.

librdkafka does not re-authenticate on existing connections when the OAUTHBEARER token refreshes ([KIP-255](https://cwiki.apache.org/confluence/display/KAFKA/KIP-255%3A+OAuth+Authentication+via+SASL%2FOAUTHBEARER)). Instead, the MSK broker closes the connection when the old token expires (~15 min lifetime), and librdkafka reconnects with the refreshed token. The ~48 minute interval corresponds to the IRSA projected token refresh (80% of the default 1-hour TTL).

The errors come from librdkafka's internal logger (the `%3|...|FAIL|` lines) and bypass Python's log formatting. They auto-resolve within seconds with no data loss.

Related issues:
- [confluent-kafka-python #1485](https://github.com/confluentinc/confluent-kafka-python/issues/1485) — oauth token not refreshing on existing connections
- [aws-msk-iam-auth #143](https://github.com/aws/aws-msk-iam-auth/issues/143) — re-authentication fails with OAUTHBEARER
- [aws-msk-iam-auth #176](https://github.com/aws/aws-msk-iam-auth/issues/176) — second re-authentication fails with default credentials

## Note
This project should absolutely be called TableFowl, but that would be an [SEO](https://www.confluent.io/product/tableflow/) and linguistic palaver.

---

Photo: Public Domain, [Wikimedia Commons](https://commons.wikimedia.org/w/index.php?curid=695982)
