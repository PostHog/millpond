"""Image build step: install the DuckDB extensions millpond loads at runtime.

Run by the Dockerfile as the runtime user. httpfs, postgres and aws come from
DuckDB's extension channel and are loaded once with signature checks on.
DuckLake is a file from a PostHog/ducklake
release, which the builder stage downloaded and checked against the pinned
SHA-256. It is installed and loaded here, and the build it reports is checked.
A mismatch fails the image build.
"""

from __future__ import annotations

import os
import sys

import duckdb


def main(path: str) -> int:
    want_build = os.environ["DUCKLAKE_SHA"]
    # INSTALL takes the extension name from the file name.
    if os.path.basename(path) != "ducklake.duckdb_extension":
        print(f"expected a file named ducklake.duckdb_extension, got {path!r}", file=sys.stderr)
        return 1

    # The channel extensions are fetched over HTTP, and the runtime
    # connections skip signature checks (they must, for the DuckLake build).
    # So verify them here: a default connection refuses to LOAD a file that
    # DuckDB did not sign, and nothing can replace the files afterwards (the
    # runtime rootfs is read-only).
    signed = duckdb.connect()
    for ext in ("httpfs", "postgres", "aws"):
        signed.execute(f"INSTALL {ext}")
        signed.execute(f"LOAD {ext}")
    signed.close()

    conn = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    conn.execute("FORCE INSTALL '" + path.replace("'", "''") + "'")
    conn.execute("LOAD ducklake")
    row = conn.execute(
        "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'ducklake' AND loaded"
    ).fetchone()
    got_build = row[0] if row else None
    if got_build != want_build:
        print(f"ducklake: loaded build {got_build!r}, expected {want_build!r}", file=sys.stderr)
        return 1
    print(f"installed ducklake build {got_build} from {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
