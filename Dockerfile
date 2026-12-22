FROM ghcr.io/astral-sh/uv:0.13.4 AS uv
FROM python:3.12-slim AS builder

COPY --from=uv /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock LICENSE ./
RUN uv sync --frozen --no-dev --no-install-project --extra msk-iam

COPY millpond/ millpond/
ARG MILLPOND_VERSION=0.0.0.dev0
ENV SETUPTOOLS_SCM_PRETEND_VERSION=$MILLPOND_VERSION
RUN uv sync --frozen --no-dev --extra msk-iam

# Install DuckDB CLI from the upstream GitHub release. duckdb-cli is a single
# static binary, so we avoid `uv tool install` here: that path installs a full
# Python venv just to PATH a self-contained C++ binary, and its default install
# location (/root/.local, mode 700 on python:3.12-slim) is unreachable by the
# non-root `millpond` runtime user. Pin the version from pyproject.toml so the
# CLI tracks the duckdb Python package.
#
# TARGETARCH is set by buildx for each platform in the build matrix
# (linux/amd64 → amd64, linux/arm64 → arm64). DuckDB names its release
# assets with the same suffix, so this drops in directly. -j on unzip
# extracts only the `duckdb` binary; the release zip also ships a LICENSE
# we don't want polluting /usr/local/bin.
# DuckLake release pin. See the comment above the install step in the final
# stage. The file is fetched here because this stage has curl.
ARG DUCKLAKE_TAG=v1.0-posthog.10
ARG DUCKLAKE_SHA256_AMD64=8dcb9fcae180bde597b73402163f938b2b30ff226972a011e3a9bc18f56606d8
ARG DUCKLAKE_SHA256_ARM64=cd8467ef3425ee5d0ecc1e3a196fb115ad5e84c53326b68985d88c1827cc60c7
ARG TARGETARCH
RUN test -n "$TARGETARCH" \
    && case "$TARGETARCH" in amd64|arm64) ;; *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; esac \
    && V=$(python -c "import tomllib; d=tomllib.load(open('pyproject.toml','rb'))['project']['dependencies']; print(next(x.split('==')[1] for x in d if x.startswith('duckdb==')))") \
    && apt-get update && apt-get install -y --no-install-recommends curl unzip \
    && curl -fsSL "https://github.com/duckdb/duckdb/releases/download/v${V}/duckdb_cli-linux-${TARGETARCH}.zip" -o /tmp/duckdb.zip \
    && unzip -j -d /usr/local/bin /tmp/duckdb.zip duckdb \
    && chmod 0755 /usr/local/bin/duckdb \
    && rm /tmp/duckdb.zip \
    && case "$TARGETARCH" in amd64) DUCKLAKE_SHA256="$DUCKLAKE_SHA256_AMD64" ;; arm64) DUCKLAKE_SHA256="$DUCKLAKE_SHA256_ARM64" ;; esac \
    && curl -fsSL "https://github.com/PostHog/ducklake/releases/download/${DUCKLAKE_TAG}/ducklake-linux-${TARGETARCH}.duckdb_extension" -o /tmp/ducklake.duckdb_extension \
    && echo "${DUCKLAKE_SHA256}  /tmp/ducklake.duckdb_extension" | sha256sum -c - \
    && apt-get remove -y curl unzip && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*

FROM python:3.12-slim

# postgresql-client: the justfile's bootstrap-index-* recipes shell out to
# psql for CREATE INDEX CONCURRENTLY (cannot run inside a transaction, so
# the python/duckdb connection path is not a substitute).
RUN apt-get update && apt-get install -y --no-install-recommends just=1.40.0* postgresql-client && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/.venv /app/.venv
COPY --from=builder /app/millpond /app/millpond
COPY --from=builder /usr/local/bin/duckdb /usr/local/bin/duckdb
COPY tools/justfile /justfile
COPY tools/ducklake_maintenance.py /app/tools/ducklake_maintenance.py
COPY tools/ducklake_maintenance.sql /app/tools/ducklake_maintenance.sql
COPY tools/ducklake_metrics.py /app/tools/ducklake_metrics.py

# Shell banner: interactive shells (kubectl exec) print which DuckLake
# catalog the container targets, derived from DUCKLAKE_* env (override the
# label with MILLPOND_SHELL_LABEL). Debian bash reads /etc/bash.bashrc for
# interactive non-login shells; appended at build because the runtime
# rootfs is read-only.
COPY tools/shell-banner.bashrc /tmp/shell-banner.bashrc
RUN cat /tmp/shell-banner.bashrc >> /etc/bash.bashrc && rm /tmp/shell-banner.bashrc

ENV PATH="/app/.venv/bin:$PATH"

RUN useradd --create-home --shell /bin/false millpond
USER millpond

# Pre-install DuckDB extensions at build time to avoid runtime network dependency.
# Must run as millpond user so extensions land in ~/.duckdb/extensions/ (not /root/).
# httpfs must be installed before ducklake — there's a race condition with S3 access
# if ducklake loads first and tries to use httpfs before it's available.
#
# DuckLake is PostHog's build (github.com/PostHog/ducklake, branch
# posthog/v1.5.5), not the one DuckDB's extension channel serves. The channel
# build copies ducklake_snapshot and ducklake_snapshot_changes to the client
# on every commit retry; on a busy Postgres catalog a retry then never wins
# and the consumer exhausts its retries and restarts (PostHog/ducklake#52).
# A release is immutable, and the builder stage checks the file against the
# SHA-256 the release published, so the build cannot drift. The build is not signed by
# DuckDB: every DuckDB connection in this image opens with
# allow_unsigned_extensions (millpond/ducklake.py, tools/ducklake_maintenance.py,
# the justfile shell), or LOAD ducklake fails.
# To move to a new release, update the tag and both checksums (the release's
# SHA256SUMS, in the builder stage) and DUCKLAKE_SHA (the first 8 hex of the tagged commit, which
# is what the loaded extension reports).
# aws: required by CREATE SECRET (TYPE s3, PROVIDER credential_chain) — the
# Pod-Identity path the tenant maintenance crons use. Without it DuckDB
# auto-installs at runtime, which dies on a read-only root filesystem.
ARG DUCKLAKE_SHA=cbca48d5
COPY --from=builder /tmp/ducklake.duckdb_extension /opt/ducklake/ducklake.duckdb_extension
COPY tools/install_ducklake.py /tmp/install_ducklake.py
RUN python /tmp/install_ducklake.py /opt/ducklake/ducklake.duckdb_extension

# Build-time smoke test for the duckdb CLI as the runtime user. Catches any
# regression where the CLI is installed somewhere the `millpond` user can't
# execute it (the failure mode we just patched). Cheap (~ms) and runs in the
# same layer the regression would land in.
RUN duckdb -c "SELECT 1;" >/dev/null

# The Rust VARIANT codec must be in the final image. `pyhoglake[variant-codec]`
# installs it only where its wheel markers match (CPython on linux
# x86_64/aarch64, among others) and installs NOTHING otherwise, so a
# platform the markers miss would build a green image whose every variant
# row encodes in Python at 6-10x the CPU (whale-shaped rows: ~27 us/row
# native vs ~172 us/row Python on an M4, more on Graviton), and whose
# pods the sink then refuses to point at a variant table (MILLPOND_ALLOW_PYTHON_VARIANT_CODEC).
# Both image platforms (linux/amd64, linux/arm64) are covered; assert it
# rather than trust it, through pyhoglake's own selector so what is
# checked is what the flush path will use. As the runtime user, in the
# venv the ENTRYPOINT runs.
RUN python -c "from pyhoglake import _variant_backend as b; m, why = b.native(); assert m is not None, f'pyhoglake-variant-codec is not importable in the final image: {why}'"

# Health check for non-K8s environments (K8s uses liveness/readiness probes in statefulset.yaml).
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --retries=3 CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8000/healthz')"]

ENTRYPOINT ["millpond"]
