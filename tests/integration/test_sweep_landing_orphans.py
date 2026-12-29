"""sweep-landing-orphans on a real lake: Postgres catalog, S3 storage (MinIO), driven through main().

Mocks cannot cover what matters here: which catalog rows the reference query
finds, how the store reports timestamps and ETags, and that DuckLake's own
cleanup still works afterwards.

The store stamps LastModified itself, so files cannot be backdated. Instead the
"fresh" file is uploaded last and the tool's clock is moved so the cutoff falls
exactly on it.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import subprocess
import time
import uuid
from datetime import timedelta

import boto3
import duckdb
import ducklake_maintenance as dm
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.config import Config

from tests.hoglake_stack import stack
from tests.integration.postgres_server import _free_port

pytestmark = pytest.mark.integration

MINIO_IMAGE = "cgr.dev/chainguard/minio:latest"  # the image the compose stacks use
ACCESS_KEY, SECRET_KEY = "minioadmin", "minioadmin"
PREFIX = "lake/"
RUN = "0b7c9a52-4f0e-4c57-9d0b-6a3c1f2e8d11"

ROOT = f"{PREFIX}_ph_imports/main/t/{RUN}/job"
TABLE = f"{PREFIX}main/t/_imports/{RUN}/job"
LIVE = f"{ROOT}-1/live.parquet"
ENDED = f"{ROOT}-1/ended.parquet"
QUEUED = f"{ROOT}-1/queued.parquet"
RELATIVE = f"{TABLE}-1/relative.parquet"
OLD = f"{TABLE}-2/part-0/old.parquet"
FRESH = f"{TABLE}-3/fresh.parquet"
# Not landing files, all unreferenced and old: never candidates.
OTHERS = {
    f"{PREFIX}main/t/ducklake-{RUN}.parquet",
    f"{PREFIX}main/t/loose.parquet",
    f"{PREFIX}main/t/_imports/not-a-uuid/job/x.parquet",
    f"{PREFIX}_ph_imports/main/t/{RUN}/no-job.parquet",
    f"{PREFIX}exports/x.parquet",
}


@pytest.fixture(scope="module")
def minio():
    """host:port of a throwaway MinIO."""
    if not stack.docker_available():
        stack.require_or_skip("no docker for MinIO")
    port = _free_port()
    name = f"millpond-minio-it-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--name", name, "-p", f"127.0.0.1:{port}:9000", "--tmpfs", "/data"]
        + ["-e", f"MINIO_ROOT_USER={ACCESS_KEY}", "-e", f"MINIO_ROOT_PASSWORD={SECRET_KEY}"]
        + [MINIO_IMAGE, "server", "/data"],
        check=True,
        capture_output=True,
        timeout=600,
    )
    try:
        stack.wait_http_ok(f"http://127.0.0.1:{port}/minio/health/live")
        yield f"127.0.0.1:{port}"
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=60)


@pytest.fixture()
def store(minio):
    """(client, lake bucket, audit bucket), fresh per test."""
    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://{minio}",
        region_name="us-east-1",
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(s3={"addressing_style": "path"}),
    )
    suffix = uuid.uuid4().hex[:8]
    buckets = [f"lake-{suffix}", f"audit-{suffix}"]
    for bucket in buckets:
        s3.create_bucket(Bucket=bucket)
    return s3, *buckets


def _parquet(src: str) -> bytes:
    out = io.BytesIO()
    pq.write_table(pa.table({"src": [src]}), out)
    return out.getvalue()


def _objects(s3, bucket: str) -> dict:
    return {o["Key"]: o["LastModified"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])}


@pytest.fixture()
def lake(store, minio, catalog_db, pg, monkeypatch):
    """The six files of the scenario plus the ones the sweep must not consider."""
    s3, bucket, _ = store
    probe = duckdb.connect()
    try:
        probe.execute("INSTALL httpfs; INSTALL postgres; INSTALL ducklake")
    except duckdb.Error:
        pytest.skip("duckdb extensions unavailable (offline?)")
    finally:
        probe.close()
    for name, value in {
        "DUCKLAKE_DATA_PATH": f"s3://{bucket}/{PREFIX}",
        "DUCKDB_S3_ENDPOINT": minio,
        "DUCKDB_S3_USE_SSL": "false",
        "DUCKDB_S3_URL_STYLE": "path",
        "DUCKDB_S3_REGION": "us-east-1",
        "DUCKDB_S3_ACCESS_KEY_ID": ACCESS_KEY,
        "DUCKDB_S3_SECRET_ACCESS_KEY": SECRET_KEY,
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)

    for key in (LIVE, ENDED, QUEUED, RELATIVE, OLD, *OTHERS):
        s3.put_object(Bucket=bucket, Key=key, Body=_parquet(key.rsplit("/", 1)[-1]))
    conn = dm.connect()
    conn.execute(f"CALL ducklake_set_option('{dm.ATTACH_NAME}', 'data_inlining_row_limit', 0)")
    conn.execute(f"CREATE TABLE {dm.ATTACH_NAME}.main.t (src VARCHAR)")
    for key in (LIVE, ENDED, RELATIVE):
        conn.execute(f"CALL ducklake_add_data_files('{dm.ATTACH_NAME}', 't', 's3://{bucket}/{key}')")
    conn.execute(f"DELETE FROM {dm.ATTACH_NAME}.main.t WHERE src = 'ended.parquet'")
    conn.close()
    pg.execute(
        "UPDATE ducklake_data_file SET path = %s, path_is_relative = true WHERE path LIKE '%%/relative.parquet'",
        (RELATIVE.removeprefix(f"{PREFIX}main/t/"),),
    )
    pg.execute(
        "INSERT INTO ducklake_files_scheduled_for_deletion VALUES (999, %s, true, now())",
        (QUEUED.removeprefix(PREFIX),),
    )
    # The scenario is only worth something if the catalog looks as described.
    rows = pg.execute("SELECT path, path_is_relative, end_snapshot IS NULL FROM ducklake_data_file").fetchall()
    assert sorted(rows) == sorted(
        [
            (f"s3://{bucket}/{LIVE}", False, True),
            (f"s3://{bucket}/{ENDED}", False, False),
            (RELATIVE.removeprefix(f"{PREFIX}main/t/"), True, True),
        ]
    )

    time.sleep(1.1)  # HeadObject has whole seconds only
    s3.put_object(Bucket=bucket, Key=FRESH, Body=_parquet("fresh"))
    fresh_at = _objects(s3, bucket)[FRESH]
    monkeypatch.setattr(dm, "_utcnow", lambda: fresh_at + timedelta(hours=72))
    pg.execute("UPDATE ducklake_snapshot SET snapshot_time = %s", (fresh_at + timedelta(hours=48),))
    return s3, bucket


def _printed(capsys) -> dict[str, str]:
    return dict(field.split("=", 1) for field in capsys.readouterr().out.split())


def _table(bucket: str) -> list[str]:
    conn = dm.connect()
    with contextlib.closing(conn):
        return [r[0] for r in conn.execute(f"SELECT src FROM {dm.ATTACH_NAME}.main.t ORDER BY src").fetchall()]


def test_only_the_old_unreferenced_file_is_deleted(lake, pg, tmp_path, capsys):
    s3, bucket = lake
    before = set(_objects(s3, bucket))
    manifest = tmp_path / "manifest.json"

    dm.main(["sweep-landing-orphans", "--manifest-out", str(manifest)])

    printed = _printed(capsys)
    assert printed["sha256"] == hashlib.sha256(manifest.read_bytes()).hexdigest()
    assert [o["key"] for o in json.loads(manifest.read_text())["objects"]] == [OLD]
    assert set(_objects(s3, bucket)) == before, "a dry run deletes nothing"

    dm.main(
        ["sweep-landing-orphans", "--apply", "--from-manifest", str(manifest), "--manifest-sha256", printed["sha256"]]
    )
    assert set(_objects(s3, bucket)) == before - {OLD}

    # cleanup-all still finds the queued file and the lake still reads.
    dm.main(["cleanup-all"])
    assert set(_objects(s3, bucket)) == before - {OLD, QUEUED}
    assert pg.execute("SELECT COUNT(*) FROM ducklake_files_scheduled_for_deletion").fetchone()[0] == 0
    assert _table(bucket) == ["live.parquet", "relative.parquet"]


def test_apply_writes_its_manifest_to_another_bucket_first(lake, store, capsys):
    s3, bucket = lake
    audit = store[2]
    before = set(_objects(s3, bucket))

    dm.main(["sweep-landing-orphans", "--apply", "--manifest-out", f"s3://{audit}/sweeps/1.json"])

    body = s3.get_object(Bucket=audit, Key="sweeps/1.json")["Body"].read()
    assert _printed(capsys)["sha256"] == hashlib.sha256(body).hexdigest()
    assert [o["key"] for o in json.loads(body)["objects"]] == [OLD]
    assert set(_objects(s3, bucket)) == before - {OLD}


def test_file_registered_after_the_catalog_was_read_is_kept(lake, pg, tmp_path, monkeypatch):
    """The per-batch check has to see commits newer than the run's own transaction."""
    s3, bucket = lake
    write = dm._write_landing_manifest

    def register_then_write(*args):
        pg.execute(
            "INSERT INTO ducklake_files_scheduled_for_deletion VALUES (998, %s, true, now())",
            (OLD.removeprefix(PREFIX),),
        )
        return write(*args)

    monkeypatch.setattr(dm, "_write_landing_manifest", register_then_write)
    dm.main(["sweep-landing-orphans", "--apply", "--manifest-out", str(tmp_path / "m.json")])

    assert OLD in _objects(s3, bucket)


def test_missing_live_files_fail_the_run_with_their_keys(lake, tmp_path, caplog):
    """Live rows only: the ended file is gone too, and that is not reported."""
    s3, bucket = lake
    for key in (LIVE, RELATIVE, ENDED):
        s3.delete_object(Bucket=bucket, Key=key)
    # Keep one referenced file in storage, or the self-check stops the run first.
    assert QUEUED in _objects(s3, bucket)

    with pytest.raises(dm._LandingAbort) as e:
        dm.main(["sweep-landing-orphans", "--apply", "--manifest-out", str(tmp_path / "m.json")])

    assert e.value.reason == "live_missing"
    assert OLD not in _objects(s3, bucket), "the check runs after the deletes"
    reported = [r.args[1] for r in caplog.records if "live data file is missing" in r.msg]
    assert reported == sorted([LIVE, RELATIVE])


def test_dry_run_works_while_other_maintenance_holds_the_lock(lake, pg, tmp_path):
    s3, bucket = lake
    before = set(_objects(s3, bucket))
    manifest = tmp_path / "manifest.json"
    pg.execute(f"SELECT pg_advisory_lock({dm.ADVISORY_LOCK_KEY_SQL})")

    dm.main(["sweep-landing-orphans", "--manifest-out", str(manifest)])
    assert [o["key"] for o in json.loads(manifest.read_text())["objects"]] == [OLD]

    with pytest.raises(dm._LandingAbort) as e:
        dm.main(["sweep-landing-orphans", "--apply", "--manifest-out", str(manifest)])
    assert e.value.reason == "lock"
    assert set(_objects(s3, bucket)) == before


def test_oldest_snapshot_holds_the_cutoff_back(lake, pg, tmp_path):
    s3, bucket = lake
    pg.execute("UPDATE ducklake_snapshot SET snapshot_time = %s", (_objects(s3, bucket)[OLD] + timedelta(hours=24),))
    manifest = tmp_path / "manifest.json"

    dm.main(["sweep-landing-orphans", "--manifest-out", str(manifest)])

    assert json.loads(manifest.read_text())["objects"] == []


def test_batch_check_finds_every_kind_of_reference(lake, pg):
    """The same query, narrowed to a batch's file names, as each delete runs it."""
    _, bucket = lake
    data_path = f"s3://{bucket}/{PREFIX}"
    objects = [dm._LandingObject(key, 1, dm._utcnow(), "e") for key in (LIVE, ENDED, QUEUED, RELATIVE, OLD, FRESH)]
    names = [o.key.rsplit("/", 1)[-1] for o in objects]

    references = dm._landing_references(pg, data_path, names)

    assert [o.key for o in dm._unreferenced_landing(objects, references, PREFIX)] == [OLD, FRESH]
    assert dm._landing_references(pg, data_path, ["other.parquet"]) == set()
    # A batch where every key changed or vanished has no names to ask for.
    assert dm._landing_references(pg, data_path, []) == set()


def test_live_landing_files_are_the_unended_ones_resolved(lake, pg):
    data_path = f"s3://{lake[1]}/{PREFIX}"
    assert sorted(dm._live_landing_files(pg, data_path)) == sorted(
        [[f"s3://{lake[1]}/{LIVE}"], [f"s3://{lake[1]}/{RELATIVE}"]]
    )


def test_catalog_for_another_data_path_aborts(lake, pg):
    pg.execute("UPDATE ducklake_metadata SET value = 's3://elsewhere/' WHERE key = 'data_path' AND scope IS NULL")
    with pytest.raises(dm._LandingAbort, match="data_path"):
        dm._check_catalog_data_path(pg, f"s3://{lake[1]}/{PREFIX}")
