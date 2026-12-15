"""E2E test: full pipeline from a local Kafka broker through main.py to a
real hoglake server.

Mirrors tests/e2e/test_e2e.py's harness shape with destination=hoglake:
the throwaway stack (compose project `millpond-hog-it`, e2e profile adds
a single-node KRaft Kafka; every port a high 127.0.0.1 bind) is booted,
events are produced to Kafka, and millpond's real entry point runs as a
host subprocess consuming them into the hoglake catalog. End-state row
counts must match the produced events exactly.

Run explicitly:
    uv run pytest tests/e2e/test_hoglake_e2e.py -v -s
"""

from __future__ import annotations

import json
import logging
import os
import signal
import subprocess
import sys
import time
import uuid as uuidlib
from pathlib import Path

import httpx
import pytest

from tests.hoglake_stack import stack

pytestmark = pytest.mark.e2e

TOPIC = "hog-e2e-events"
PARTITIONS = 4
CATALOG = "millpond-e2e"
BUCKET = "millpond-e2e"
NAMESPACE = "e2e"
TABLE = "events"
HTTP_PORT = 28000
N_EVENTS = 600
TEAMS = (101, 202)

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def e2e_stack():
    stack.ensure_available()
    stack.up(profile="e2e")
    try:
        # Same pin assertion as the integration suite: read the image
        # back off the daemon rather than trusting the substitution. See
        # tests/hoglake_stack/stack.py's `running_server_image`.
        running = stack.running_server_image()
        assert running == stack.server_image(), (
            f"the hoglake-server container is running {running!r}, not the pinned {stack.server_image()!r}"
        )
        logging.getLogger(__name__).warning("hoglake server image under test: %s", running)
        stack.make_bucket(BUCKET)
        _wait_for_kafka()
        yield stack
    finally:
        stack.down()


def _wait_for_kafka(timeout_s: float = 90.0) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": stack.KAFKA_BOOTSTRAP})
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            admin.list_topics(timeout=5)
            return
        except Exception:
            time.sleep(2)
    raise TimeoutError("Kafka broker not reachable")


def _create_topic(topic: str = TOPIC, partitions: int = PARTITIONS) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": stack.KAFKA_BOOTSTRAP})
    fut = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic]
    try:
        fut.result(timeout=30)
    except Exception as e:  # already exists on rerun within a session
        if "already exists" not in str(e).lower():
            raise


def _wait_for_group_coordinator(topic: str = TOPIC, table: str = TABLE, timeout_s: float = 60.0) -> None:
    """First offset commit on a fresh single-node broker races the
    __consumer_offsets creation; poll the coordinator until it answers
    (same reason the ducklake compose's kafka-init loops on
    kafka-consumer-groups.sh)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": stack.KAFKA_BOOTSTRAP,
            "group.id": f"millpond-hoglake-{topic}-{table}",
            "enable.auto.commit": False,
        }
    )
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline:
            try:
                consumer.committed([TopicPartition(topic, 0)], timeout=5)
                return
            except Exception:
                time.sleep(2)
        raise TimeoutError("Kafka group coordinator not ready")
    finally:
        consumer.close()


def _produce_events(n: int) -> None:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": stack.KAFKA_BOOTSTRAP})
    for i in range(n):
        record = {
            "uuid": str(uuidlib.uuid4()),
            "event": "pageview" if i % 2 == 0 else "$autocapture",
            "team_id": TEAMS[i % len(TEAMS)],
            "distinct_id": f"user-{i % 50}",
            "properties": json.dumps({"i": i, "browser": "firefox"}),
            "timestamp": "2026-09-17 12:00:00.123",
        }
        producer.produce(TOPIC, value=json.dumps(record).encode(), partition=i % PARTITIONS)
        if i % 100 == 0:
            producer.poll(0)
    remaining = producer.flush(30)
    assert remaining == 0, f"{remaining} events unflushed"


def _millpond_env(**overrides: str) -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("MILLPOND_", "HOGLAKE_", "DUCKLAKE_", "KAFKA_", "FLUSH_", "DUCKDB_"))
    }
    env.update(
        {
            "MILLPOND_DESTINATION": "hoglake",
            "KAFKA_BOOTSTRAP_SERVERS": stack.KAFKA_BOOTSTRAP,
            "KAFKA_TOPIC": TOPIC,
            "REPLICA_COUNT": "1",
            "POD_NAME": "millpond-hog-e2e-0",
            "HOGLAKE_URL": stack.SERVER_URL,
            "HOGLAKE_CATALOG": CATALOG,
            "HOGLAKE_NAMESPACE": NAMESPACE,
            "HOGLAKE_TABLE": TABLE,
            "HOGLAKE_DATA_PATH": f"s3://{BUCKET}/lake/",
            "HOGLAKE_S3_ENDPOINT": stack.MINIO_URL,
            "HOGLAKE_S3_ACCESS_KEY": stack.S3_ACCESS_KEY,
            "HOGLAKE_S3_SECRET_KEY": stack.S3_SECRET_KEY,
            "HOGLAKE_PARTITION_BY": "team_id,month(_inserted_at)",
            "MILLPOND_SORT_BY": "team_id",
            "MILLPOND_HTTP_PORT": str(HTTP_PORT),
            "MILLPOND_LOG_FORMAT": "text",
            "FLUSH_SIZE": "262144",
            "FLUSH_INTERVAL_MS": "2000",
            "FETCH_MIN_BYTES": "1",
        }
    )
    env.update(overrides)
    return env


@pytest.fixture(scope="module")
def pipeline(e2e_stack, tmp_path_factory):
    """Produce events, run millpond's real entry point as a subprocess,
    wait for all rows to land, then SIGTERM it. Yields (client, log_path,
    exit_code_getter)."""
    from pyhoglake import HoglakeClient, S3Config

    _create_topic()
    _wait_for_group_coordinator()
    _produce_events(N_EVENTS)

    log_path = tmp_path_factory.mktemp("millpond") / "millpond.log"
    proc = subprocess.Popen(
        [sys.executable, "-m", "millpond.main"],
        cwd=str(REPO_ROOT),
        env=_millpond_env(),
        stdout=open(log_path, "w"),
        stderr=subprocess.STDOUT,
    )

    client = HoglakeClient(
        stack.SERVER_URL,
        s3=S3Config(
            access_key=stack.S3_ACCESS_KEY,
            secret_key=stack.S3_SECRET_KEY,
            endpoint_override=stack.MINIO_URL,
        ),
    )

    health_during_run: int | None = None
    metrics_during_run: str = ""
    try:
        deadline = time.monotonic() + 150
        count = -1
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                pytest.fail(f"millpond exited early ({proc.returncode}); log:\n{log_path.read_text()[-4000:]}")
            count = _count(client)
            if health_during_run is None:
                try:
                    health_during_run = httpx.get(f"http://127.0.0.1:{HTTP_PORT}/healthz", timeout=2).status_code
                    metrics_during_run = httpx.get(f"http://127.0.0.1:{HTTP_PORT}/metrics", timeout=2).text
                except Exception:
                    health_during_run = None
            if count >= N_EVENTS:
                break
            time.sleep(2)

        # One more probe now that the pipeline is warm (the first may have
        # fired before the server thread was up).
        try:
            health_during_run = httpx.get(f"http://127.0.0.1:{HTTP_PORT}/healthz", timeout=2).status_code
            metrics_during_run = httpx.get(f"http://127.0.0.1:{HTTP_PORT}/metrics", timeout=2).text
        except Exception:
            pass

        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)

        yield client, log_path, proc, count, health_during_run, metrics_during_run
    finally:
        if proc.poll() is None:
            proc.kill()
        client.close()


def _metric_samples(metrics_text: str) -> dict[str, float]:
    """Sum every sample in the scraped exposition by sample name.

    Parsed with prometheus_client's own text parser rather than by regex,
    so what the assertions read is what a scraper would read. Summed
    across label sets because one pod serves one (pipeline,
    broker_source) pair and the sum is then that pair's value — the
    `_bucket` series are summed too and are not what any caller here
    asks for.
    """
    from prometheus_client.parser import text_string_to_metric_families

    totals: dict[str, float] = {}
    for family in text_string_to_metric_families(metrics_text):
        for sample in family.samples:
            totals[sample.name] = totals.get(sample.name, 0.0) + sample.value
    return totals


def _count(client) -> int:
    return _count_in(client, CATALOG, NAMESPACE, TABLE)


def _count_in(client, catalog: str, namespace: str, table: str) -> int:
    from pyhoglake import NotFoundError

    try:
        resolved = client.catalog(catalog).namespace(namespace).table(table)
    except NotFoundError:
        return 0
    return sum(f.record_count for f in resolved.files())


class TestHoglakeE2E:
    def test_all_produced_events_land_exactly_once(self, pipeline):
        client, log_path, proc, count, *_ = pipeline
        assert count == N_EVENTS, f"expected {N_EVENTS} rows, saw {count}; log:\n{log_path.read_text()[-4000:]}"
        # Steady final state (no in-flight flush after SIGTERM drained).
        assert _count(client) == N_EVENTS

    def test_clean_shutdown(self, pipeline):
        *_, proc, _count_, _h, _m = pipeline
        assert proc.returncode == 0

    def test_table_shape(self, pipeline):
        client, *_ = pipeline
        table = client.catalog(CATALOG).namespace(NAMESPACE).table(TABLE)
        types = {c.name: c.type for c in table.columns}
        assert types["uuid"] == "string"
        assert types["event"] == "string"
        assert types["team_id"] == "long"
        assert types["properties"] == "string"  # TEXT — no variant
        assert types["_inserted_at"] == "timestamptz"

    def test_partition_spec_applied_and_fanned_out(self, pipeline):
        client, *_ = pipeline
        table = client.catalog(CATALOG).namespace(NAMESPACE).table(TABLE)
        info = table.info()
        assert info.partition_spec is not None
        transforms = [f.transform for f in info.partition_spec.fields]
        assert transforms == ["identity", "month"]
        team_values = {f.partition_values[0] for f in table.files()}
        assert team_values == {str(t) for t in TEAMS}

    def test_sort_order_declared(self, pipeline):
        client, *_ = pipeline
        info = client.catalog(CATALOG).namespace(NAMESPACE).table(TABLE).info()
        assert info.sort_spec is not None
        assert [f.direction for f in info.sort_spec.fields] == ["asc"]

    def test_health_and_metrics_endpoints_served(self, pipeline):
        *_, health, metrics_text = pipeline
        assert health == 200
        assert "millpond_records_written_total" in metrics_text
        assert "millpond_hoglake_files_written_total" in metrics_text

    def test_flush_fanout_matches_the_objects_the_catalog_holds(self, pipeline):
        """The fanout histograms, reconciled against the real catalog.

        This is the one assertion the unit suite cannot make. Rows per
        object are read off each file registration's `record_count`, which
        pyhoglake fills from that object's own parquet footer — a field a
        mocked `prepare_append_tables` can only promise. Here the
        registrations are real: every object the catalog holds was
        observed exactly once, and the rows summed over those
        observations are the events that were produced. A `record_count`
        that went missing or turned approximate fails here and nowhere
        else.
        """
        client, _log_path, _proc, _count, _health, metrics_text = pipeline
        samples = _metric_samples(metrics_text)
        registered = len(client.catalog(CATALOG).namespace(NAMESPACE).table(TABLE).files())
        # Nothing in this stack deletes or compacts, so every object ever
        # registered is still live and the histogram's `_sum` is exactly
        # the catalog's file count.
        assert samples["millpond_flush_files_sum"] == registered
        # One rows observation per object, and they account for every
        # produced event exactly once.
        assert samples["millpond_flush_file_rows_count"] == registered
        assert samples["millpond_flush_file_rows_sum"] == N_EVENTS
        # At least one flush, and never more flushes than objects.
        assert 1 <= samples["millpond_flush_files_count"] <= registered


class TestRecoveryLedgerRestartE2E:
    """Real Kafka -> millpond main -> Hoglake restart with the durable ledger."""

    def test_restart_resumes_from_ledger_and_does_not_replay(self, e2e_stack, tmp_path):
        import sqlite3

        from confluent_kafka import Producer
        from pyhoglake import HoglakeClient, S3Config

        topic = "hog-e2e-recovery"
        catalog = "millpond-e2e-recovery"
        bucket = "millpond-e2e-recovery"
        namespace = "recovery"
        table = "events"
        http_port = HTTP_PORT + 1
        state = tmp_path / "recovery.db"
        stack.make_bucket(bucket)
        _create_topic(topic, partitions=1)
        _wait_for_group_coordinator(topic, table)

        def produce(count: int, start: int, *, tombstone_first: bool = False) -> None:
            producer = Producer({"bootstrap.servers": stack.KAFKA_BOOTSTRAP})
            if tombstone_first:
                producer.produce(topic, value=None, key=b"tombstone", partition=0)
            for i in range(count):
                record = {
                    "uuid": str(uuidlib.uuid4()),
                    "event": "pageview",
                    "team_id": TEAMS[(start + i) % len(TEAMS)],
                    "distinct_id": f"recovery-user-{start + i}",
                    "properties": json.dumps({"i": start + i}),
                    "timestamp": "2026-09-17 12:00:00.123",
                }
                producer.produce(topic, value=json.dumps(record).encode(), partition=0)
                if i % 50 == 0:
                    producer.poll(0)
            remaining = producer.flush(30)
            assert remaining == 0, f"{remaining} events unflushed"

        def checkpoint_offset() -> int | None:
            if not state.exists():
                return None
            try:
                conn = sqlite3.connect(f"file:{state}?mode=ro", uri=True)
                try:
                    row = conn.execute(
                        "SELECT committed_offset FROM checkpoints WHERE topic = ? AND partition_id = 0",
                        (topic,),
                    ).fetchone()
                finally:
                    conn.close()
            except sqlite3.Error:
                return None
            return int(row[0]) if row is not None else None

        def kafka_committed_offset() -> int:
            from confluent_kafka import Consumer, TopicPartition

            consumer = Consumer(
                {
                    "bootstrap.servers": stack.KAFKA_BOOTSTRAP,
                    "group.id": f"millpond-hoglake-{topic}-{table}",
                    "enable.auto.commit": False,
                }
            )
            try:
                return consumer.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
            finally:
                consumer.close()

        def bootstrap_sparse_rows() -> list[tuple[str, int, int, int]]:
            if not state.exists():
                return []
            try:
                conn = sqlite3.connect(f"file:{state}?mode=ro", uri=True)
                try:
                    return conn.execute(
                        "SELECT topic, partition_id, first_offset, last_offset "
                        "FROM bootstrap_sparse_ranges ORDER BY topic, partition_id, first_offset"
                    ).fetchall()
                finally:
                    conn.close()
            except sqlite3.Error:
                return []

        env = _millpond_env(
            KAFKA_TOPIC=topic,
            POD_NAME="millpond-hog-e2e-recovery-0",
            HOGLAKE_CATALOG=catalog,
            HOGLAKE_NAMESPACE=namespace,
            HOGLAKE_TABLE=table,
            HOGLAKE_DATA_PATH=f"s3://{bucket}/lake/",
            MILLPOND_HTTP_PORT=str(http_port),
            MILLPOND_RECOVERY_STATE_PATH=str(state),
        )
        client = HoglakeClient(
            stack.SERVER_URL,
            s3=S3Config(
                access_key=stack.S3_ACCESS_KEY,
                secret_key=stack.S3_SECRET_KEY,
                endpoint_override=stack.MINIO_URL,
            ),
        )
        log_path = tmp_path / "millpond-recovery.log"

        def run_until(expected_rows: int, expected_checkpoint: int, *, after_start=None) -> None:
            proc = subprocess.Popen(
                [sys.executable, "-m", "millpond.main"],
                cwd=str(REPO_ROOT),
                env=env,
                stdout=open(log_path, "a"),
                stderr=subprocess.STDOUT,
            )
            try:
                if after_start is not None:
                    after_start(proc)
                deadline = time.monotonic() + 120
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        pytest.fail(f"millpond exited early ({proc.returncode}); log:\n{log_path.read_text()[-6000:]}")
                    if (
                        _count_in(client, catalog, namespace, table) >= expected_rows
                        and (checkpoint_offset() or -1) >= expected_checkpoint
                    ):
                        break
                    time.sleep(1)
                else:
                    pytest.fail(
                        f"timed out waiting for {expected_rows} rows and checkpoint {expected_checkpoint}; "
                        f"count={_count_in(client, catalog, namespace, table)} "
                        f"checkpoint={checkpoint_offset()}; log:\n{log_path.read_text()[-6000:]}"
                    )
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)
                assert proc.returncode == 0, log_path.read_text()[-6000:]
            finally:
                if proc.poll() is None:
                    proc.kill()

        try:
            # A tombstone that arrives before the destination table exists
            # must be persisted durably before any row binds the scope.
            produce(0, 0, tombstone_first=True)

            def produce_rows_after_bootstrap_persisted(proc) -> None:
                deadline = time.monotonic() + 120
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        pytest.fail(f"millpond exited early ({proc.returncode}); log:\n{log_path.read_text()[-6000:]}")
                    if bootstrap_sparse_rows() == [(topic, 0, 0, 0)]:
                        break
                    time.sleep(0.5)
                else:
                    pytest.fail(
                        f"timed out waiting for durable cold-start tombstone; "
                        f"bootstrap={bootstrap_sparse_rows()}; log:\n{log_path.read_text()[-6000:]}"
                    )
                produce(10, 1)

            run_until(10, 11, after_start=produce_rows_after_bootstrap_persisted)
            assert _count_in(client, catalog, namespace, table) == 10
            assert kafka_committed_offset() == 11
            assert bootstrap_sparse_rows() == []

            # A tombstone-only poll has no Hoglake append. The sparse
            # prefix must still advance the ledger and commit to Kafka.
            produce(0, 0, tombstone_first=True)
            run_until(10, 12)
            assert checkpoint_offset() == 12
            assert kafka_committed_offset() == 12

            produce(5, 10)
            run_until(15, 17)
            assert _count_in(client, catalog, namespace, table) == 15
            assert checkpoint_offset() == 17
            assert kafka_committed_offset() == 17
        finally:
            client.close()
