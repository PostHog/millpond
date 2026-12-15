"""Sink protocol — the thin interface between main.py and a destination backend.

A `Sink` is the only thing `main.py` knows about. Both `DuckLakeSink` and
`HoglakeSink` implement it; `make_sink(cfg)` picks one based on
`cfg.destination`. A given Millpond pod writes to exactly one destination
for its lifetime — there is no per-batch routing.

This seam existed once before (DuckLake + Iceberg + icebox; last shipped
at tag `final-iceberg`) and was removed with the iceberg backends. It is
recovered here for the hoglake destination, with one deliberate change:
`write()` now returns the record count actually written (the DuckLake
backend grew that return value for the VARIANT companion-collision skip
path while the seam was gone, and main.py feeds it to
`records_written_total`).

This module also exports two shared helpers the backends both use:

* `SAFE_IDENTIFIER` — regex for column names that are safe to embed in
  generated SQL / send to the hoglake DDL surface. (schema.py re-exports
  it so its historical importers keep working.) It carries no LENGTH
  bound; hoglake's 128-character cap is applied in `hoglake.py`, on the
  drop path, because only that backend has one.
* `check_reserved_collision(batch_schema, reserved, backend_name)` —
  raises early with a uniform `ValueError` when a source-schema column
  collides with a backend-managed metadata column. Each backend keeps
  its own `RESERVED_COLUMNS` constant, and the two sets DIFFER:

    - DuckLake reserves `_inserted_at` plus `year/month/day/hour`,
      because its Hive-style partitioning materializes a derived column
      per partition key, so a payload key with one of those names really
      does collide.
    - Hoglake reserves `_inserted_at` only. Its partitioning is
      Iceberg-semantics transforms recorded in the catalog —
      `month(_inserted_at)` yields a partition value on the data file,
      not a `month` column — so those four names carry no meaning for
      it. See the comment on `hoglake.RESERVED_COLUMNS`.

  The sets were identical originally, to keep a deployment-time
  destination switch from changing which batches are accepted. The
  asymmetry is deliberate and safe because it runs one way only: every
  batch DuckLake accepted, hoglake also accepts. A swap can therefore
  never turn a working pipeline into a crash loop; it can only stop
  refusing four names that were never hoglake's to refuse. Sinks call
  this at the top of `write()` so the validation produces a clear error
  instead of a failure deep in the backend's append stack.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    import pyarrow as pa

    from millpond.config import Config


# Column names safe to embed in SQL / send to hoglake's DDL surface.
# Both backends apply this check; field names that don't match are skipped
# with a `records_skipped_total{reason="unsafe_field_name"}` metric bump.
SAFE_IDENTIFIER = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

# Dual-write suffix for VARIANT companion columns. Source `properties` →
# sink `properties_variant`. DuckLake-only behaviour, but the NAME lives
# here with the other shared vocabulary because config.py validates
# against it: schema.py re-exports both, and schema.py imports duckdb, so
# config.py reading them from there made every hoglake pod load duckdb at
# startup for two string constants.
VARIANT_COLUMN_SUFFIX = "_variant"


def variant_column_name(source: str) -> str:
    """Derived VARIANT companion name for a dual-written source column."""
    return f"{source}{VARIANT_COLUMN_SUFFIX}"


def check_reserved_collision(
    batch_schema: pa.Schema,
    reserved: Iterable[str],
    backend_name: str,
) -> None:
    """Raise early on source-schema collision with backend-managed columns.

    Each backend appends a metadata column at write time (`_inserted_at`).
    If a source column has the same name, the backend's append step
    explodes deep in the stack (DuckLake: duplicate column on the
    post-write projection; Hoglake: pyhoglake's align/cast refusal).
    Catch it here with a clear message instead.

    Raised at the Sink boundary — before any backend-specific work — so
    a single misconfigured producer surfaces uniformly across backends.
    """
    reserved_set = set(reserved)
    collisions = sorted(name for name in batch_schema.names if name in reserved_set)
    if collisions:
        raise ValueError(
            f"Source schema column(s) {collisions!r} collide with "
            f"{backend_name}-reserved metadata column names; rename them "
            f"upstream or filter them out before write()."
        )


class FlushHeld(RuntimeError):
    """A sink's answer for a batch it must not publish YET, and must not
    drop either.

    Neither of the write loop's two endings fits that: a retry ladder
    spends its budget in seconds on a condition that only an operator
    clears, and a permanent failure crashes the pod into a restart loop
    that re-reads the same batch from Kafka every time. So `main.py`
    treats this as its own outcome: the pending batch is kept, its
    offsets are not committed, consumption is paused (so the buffer does
    not grow), the loop keeps polling (so liveness holds), and the same
    flush is attempted again every `main._HOLD_RECHECK_S` after
    `refresh_for_held_retry()` (optional; `reset_caches()` when a sink
    has none), until the sink accepts it. Raised before anything
    is uploaded, so a held attempt leaves nothing behind in the lake.

    `hold_reason` labels the `millpond_flush_held` gauge; keep it a
    small closed set, never a column or table name.
    """

    hold_reason: str = "unspecified"


class Sink(Protocol):
    """A destination for Arrow batches. Owns its own connection, table cache, and schema state.

    Contract:
      * `write()` must not be called with a zero-row batch. `main.py` gates
        on `pending_records > 0` before flushing; backends may short-circuit
        on empty input but are not required to. (DuckLake creates the table
        eagerly on any call including empty; Hoglake refuses a zero-row
        append on a partitioned table — neither path is exercised in
        steady state.)
      * `write()` returns the record count THIS CALL actually wrote (0
        when the backend skipped the batch whole, e.g. every column was
        a VARIANT companion collision) so main.py keeps
        `records_written_total` honest. "This call" is literal: the
        hoglake backend also answers 0 when the server resolved the
        commit from a receipt, because then some earlier process
        published the rows and this one published none.
      * `reset_caches()` is invoked only by the write-retry loop in
        `main.py` after a write failure. Sinks should not self-reset
        on internal recovery; surface the failure and let the retry path
        drive cache invalidation. It also runs before every re-attempt
        of a held flush (`FlushHeld`), so the attempt re-reads what an
        operator may have changed meanwhile — unless the sink defines
        the optional `refresh_for_held_retry()`, which runs instead.
      * `write()` may raise `FlushHeld` for a batch that must wait for an
        out-of-band fix; see there.
      * `close()` is called exactly once at pod shutdown.
    """

    def write(self, batch: pa.Table) -> int:
        """Append `batch` (must be non-empty) to the destination table.
        Implementations handle schema evolution, table creation, and
        per-backend metadata columns internally. Returns the record
        count actually written."""
        ...

    def reset_caches(self) -> None:
        """Drop any cached table/schema state. Called from the write-retry path
        after a failure, so the next attempt re-checks the catalog."""
        ...

    def close(self) -> None:
        """Release any underlying resources. Called once at pod shutdown."""
        ...


def make_sink(cfg: Config, *, stream_identity: str | None = None) -> Sink:
    """Dispatch on `cfg.destination`. Imports the backend module lazily so we
    don't pay the import cost of an unused backend.

    Lazy import matters twice over: pyhoglake pulls httpx and the DuckLake
    module pulls duckdb, so each destination's pods skip the other's
    import cost — and a broken optional backend module can never take
    down the other destination's pods at import time. The lazy-import
    test in test_sink.py asserts this stays a lazy import by source
    inspection.
    """
    if cfg.destination == "ducklake":
        from millpond.ducklake import DuckLakeSink

        return DuckLakeSink(cfg)
    if cfg.destination == "hoglake":
        from millpond.hoglake import HoglakeSink

        return HoglakeSink(cfg, stream_identity=stream_identity)
    # ValueError, not RuntimeError — this is an unknown-enum input, the
    # idiomatic Python exception for "the value I got isn't in the set
    # I accept." config.load() should have already rejected this at
    # startup; reaching here means the caller bypassed config.load().
    raise ValueError(f"Unknown destination: {cfg.destination!r}")
