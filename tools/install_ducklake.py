"""Image build step: install the DuckDB extensions millpond loads at runtime.

Run by the Dockerfile as the runtime user. httpfs, postgres and aws come from
DuckDB's extension channel. DuckLake comes from a PostHog/ducklake release:
the file is downloaded, checked against the pinned SHA-256, installed, loaded,
and its reported build checked. Any mismatch fails the image build.
"""

from __future__ import annotations

import hashlib
import os
import sys
import tempfile
import urllib.request

import duckdb


def main() -> int:
    arch = os.environ["TARGETARCH"]
    if arch not in ("amd64", "arm64"):
        print(f"unsupported TARGETARCH: {arch!r}", file=sys.stderr)
        return 1
    tag = os.environ["DUCKLAKE_TAG"]
    want_build = os.environ["DUCKLAKE_SHA"]
    want_sha256 = os.environ[f"DUCKLAKE_SHA256_{arch.upper()}"]
    url = f"https://github.com/PostHog/ducklake/releases/download/{tag}/ducklake-linux-{arch}.duckdb_extension"

    with urllib.request.urlopen(url, timeout=120) as resp:
        blob = resp.read()
    got_sha256 = hashlib.sha256(blob).hexdigest()
    if got_sha256 != want_sha256:
        print(f"ducklake {tag} ({arch}): sha256 {got_sha256}, pinned {want_sha256}", file=sys.stderr)
        return 1

    conn = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    for ext in ("httpfs", "postgres", "aws"):
        conn.execute(f"INSTALL {ext}")
    # INSTALL takes the extension name from the file name.
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "ducklake.duckdb_extension")
        with open(path, "wb") as f:
            f.write(blob)
        conn.execute(f"FORCE INSTALL '{path}'")
    conn.execute("LOAD ducklake")
    row = conn.execute(
        "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'ducklake' AND loaded"
    ).fetchone()
    got_build = row[0] if row else None
    if got_build != want_build:
        print(f"ducklake {tag}: loaded build {got_build!r}, expected {want_build!r}", file=sys.stderr)
        return 1
    print(f"installed ducklake {tag} (build {got_build}, sha256 {got_sha256})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
