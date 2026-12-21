import logging
import os

import orjson
from confluent_kafka import OFFSET_INVALID, OFFSET_STORED, Consumer, IsolationLevel, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from millpond import metrics
from millpond.config import Config

log = logging.getLogger(__name__)


def _maybe_attach_oauth_cb(config: dict) -> dict:
    """If SASL OAUTHBEARER is configured, attach the MSK IAM token callback."""
    if "sasl.mechanism" in config and "sasl.mechanisms" not in config:
        log.warning(
            "sasl.mechanism (singular) is set but librdkafka uses sasl.mechanisms (plural). "
            "Use KAFKA_CONSUMER_SASL_MECHANISMS instead of KAFKA_CONSUMER_SASL_MECHANISM."
        )
    sasl_mechanism = config.get("sasl.mechanisms")
    if sasl_mechanism != "OAUTHBEARER":
        return config
    try:
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
    except ImportError:
        raise RuntimeError(
            "aws-msk-iam-sasl-signer-python is required for OAUTHBEARER auth. "
            "Install with: pip install millpond[msk-iam]"
        ) from None

    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if not region:
        raise RuntimeError("AWS_REGION or AWS_DEFAULT_REGION must be set when using OAUTHBEARER auth")

    # MSK rejects token refreshes if the session name changes between re-authentications.
    # Each call to generate_auth_token() creates a new botocore session with a random name.
    # Pin it so the principal stays stable across refreshes on the same connection.
    os.environ.setdefault("AWS_ROLE_SESSION_NAME", "millpond")
    log.info("MSK IAM auth enabled (region=%s)", region)

    def oauth_cb(config_str):
        try:
            token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(region)
            return token, expiry_ms / 1000
        except Exception:
            log.exception("MSK IAM token generation failed")
            raise

    config["oauth_cb"] = oauth_cb
    return config


def _base_kafka_config(cfg: Config) -> dict:
    """Base config shared by all Kafka clients (AdminClient, Consumer)."""
    base = {
        "bootstrap.servers": cfg.bootstrap_servers,
        "client.id": f"millpond-{cfg.topic}-{cfg.table_label}-{cfg.ordinal}",
    }
    for key, val in cfg.kafka_config_overrides:
        base[key] = val
    return _maybe_attach_oauth_cb(base)


def _on_stats(stats_json: str) -> None:
    """Parse librdkafka stats JSON and update Prometheus gauges.

    Called on the librdkafka background thread, not the main thread.
    prometheus_client Gauge.set() is thread-safe (atomic double write).
    """
    try:
        stats = orjson.loads(stats_json)
    except (orjson.JSONDecodeError, TypeError):
        return

    metrics.rdkafka_replyq.set(stats.get("replyq", 0))
    metrics.rdkafka_msg_cnt.set(stats.get("msg_cnt", 0))
    metrics.rdkafka_msg_size.set(stats.get("msg_size", 0))

    for broker_info in stats.get("brokers", {}).values():
        name = broker_info.get("name", "unknown")
        rtt = broker_info.get("rtt", {})
        # librdkafka reports RTT in microseconds; -1 means no samples
        avg = rtt.get("avg", -1)
        p99 = rtt.get("p99", -1)
        if avg >= 0:
            metrics.rdkafka_broker_rtt_avg.labels(broker=name).set(avg / 1_000_000)
        if p99 >= 0:
            metrics.rdkafka_broker_rtt_p99.labels(broker=name).set(p99 / 1_000_000)


def discover_partition_count(cfg: Config) -> int:
    """Discover partition count for the topic via broker metadata."""
    admin = AdminClient(_base_kafka_config(cfg))
    metadata = admin.list_topics(topic=cfg.topic, timeout=30)
    topic_meta = metadata.topics.get(cfg.topic)
    if topic_meta is None:
        raise RuntimeError(f"Topic {cfg.topic!r} not found")
    if topic_meta.error is not None:
        raise RuntimeError(f"Topic {cfg.topic!r} error: {topic_meta.error}")
    count = len(topic_meta.partitions)
    log.info("Discovered %d partitions for topic %s", count, cfg.topic)
    return count


def compute_assignment(partition_count: int, replica_count: int, ordinal: int) -> list[int]:
    """Compute which partitions this pod owns."""
    return [p for p in range(partition_count) if p % replica_count == ordinal]


_RECOVERY_TIMEOUT_S = 10.0


def _consumer_isolation_level(cfg: Config) -> IsolationLevel:
    """The isolation level the assigned consumer fetches with: librdkafka's
    default `read_committed` unless `isolation.level` is overridden."""
    level = str(_base_kafka_config(cfg).get("isolation.level", "read_committed")).strip().lower()
    return IsolationLevel.READ_UNCOMMITTED if level == "read_uncommitted" else IsolationLevel.READ_COMMITTED


def query_watermarks(
    admin: AdminClient, tps: list[TopicPartition], isolation_level: IsolationLevel | None = None
) -> dict[int, tuple[int, int]]:
    """Batched watermark fetch via AdminClient.list_offsets.

    `isolation_level` decides what "high" means. Unset, it is the log end
    offset (the admin client's read_uncommitted default), which is right for
    a lag gauge. A caller that COMMITS `high` as a start position must pass
    the consumer's own level: under read_committed the broker then returns
    the last stable offset, and records of a producer transaction that is
    still open are not skipped when it commits later.

    Returns dict[partition_id, (low, high)]. Partitions whose
    per-partition future raises are silently absent from the result — the
    caller treats "no watermark" as "skip this partition" so a per-leader
    metadata blip doesn't take down the whole recovery sweep.

    Two RPCs total (one OffsetSpec.earliest, one OffsetSpec.latest), each
    fan-out at the broker side; with 128+ partitions this is ~2-3s vs the
    >20min worst case of per-partition consumer.get_watermark_offsets().
    """
    if not tps:
        return {}

    try:
        earliest_futs = admin.list_offsets(
            {tp: OffsetSpec.earliest() for tp in tps},
            request_timeout=_RECOVERY_TIMEOUT_S,
        )
        latest_kwargs = {} if isolation_level is None else {"isolation_level": isolation_level}
        latest_futs = admin.list_offsets(
            {tp: OffsetSpec.latest() for tp in tps},
            request_timeout=_RECOVERY_TIMEOUT_S,
            **latest_kwargs,
        )
    except KafkaException:
        log.warning(
            "Skipping stale-offset recovery: AdminClient.list_offsets dispatch failed",
            exc_info=True,
        )
        return {}

    out: dict[int, tuple[int, int]] = {}
    for tp in tps:
        try:
            low = earliest_futs[tp].result().offset
            high = latest_futs[tp].result().offset
        except Exception:
            log.warning("Skipping watermark for %s [%d]", tp.topic, tp.partition, exc_info=True)
            continue
        out[tp.partition] = (low, high)
    return out


def _recover_stale_committed_offsets(consumer: Consumer, cfg: Config, partitions: list[int]) -> str:
    """Eagerly bring committed offsets within retention for assigned partitions.

    Without this, partitions whose stored offset is below the broker's
    log-start-offset only "recover" the next time librdkafka actually fetches a
    message from them: `auto.offset.reset` seeks the local position to
    EARLIEST/LATEST, but millpond's offsets dict (and therefore the next
    commit) is only advanced by *delivered* messages (main.py:_main_loop). On
    quiet partitions that receive zero messages during a pod's lifetime, no
    commit ever happens and the stale offset re-trips `offset_out_of_range` on
    every restart and reports inflated `millpond_consumer_lag` for those
    partitions until something delivers — see PostHog/millpond docs from
    2026-06-16.

    The recovery is a one-shot at startup:

      1. Query committed offsets for every assigned partition. Partitions that
         have never been committed (OFFSET_INVALID) are skipped — letting
         `auto.offset.reset` apply normally on first fetch is the correct
         fresh-consumer behaviour. Partitions whose committed-query carries an
         error are skipped (we'd otherwise read garbage from `.offset`).
      2. Batched query of [low, high] watermarks via AdminClient.list_offsets
         (two RPCs, not 1-per-partition). Fresh partitions are included so
         gauge seeding covers them; only committed ones enter the stale check.
      3. If committed >= low the offset is still within retention; do nothing.
      4. Committed < low: stale. The consumer fell behind retention and the
         records in [committed, low) are gone. Commit the
         `cfg.stale_offset_reset` target: `low` for "earliest" (the default),
         `high` for "latest". `low` is the next-to-fetch (first available
         record) and `high` is the next-to-be-produced; both match Kafka
         commit semantics where the committed value IS the next-to-fetch.

         This is deliberately NOT `auto.offset.reset`. That setting says
         where a partition with no committed offset starts, and an NRT
         consumer sets it to "latest" so a fresh group does not replay the
         retention window. Applied to a stale offset it also discarded
         everything still retained in [low, high): a consumer that lagged
         past retention on a partition silently lost days of that partition
         on its next restart. Every recovery is logged at ERROR and counted
         in `millpond_records_skipped_total{reason="offset_out_of_retention"}`
         with the number of records passed over.

    We intentionally drop `leader_epoch` on the recovered TopicPartition. The
    epoch reported alongside the stale committed offset refers to a leader era
    in which our target offset (low or high *now*) didn't exist; carrying it
    would be semantically wrong. Modern brokers accept `-1`/None and resolve
    the current epoch from metadata on next fetch.

      5. Never committed (fresh), when the two policies differ: commit the
         `auto.offset.reset` target explicitly (`high` for "latest"). With
         every assigned partition holding a committed offset, librdkafka's
         own reset can only fire for an offset that goes out of range while
         the pod runs, so `create()` can hand it the stale policy.

    Returns the policy `create()` must give librdkafka as
    `auto.offset.reset`: `cfg.stale_offset_reset` when every assigned
    partition is known to hold an in-range committed offset after this
    call, else `cfg.auto_offset_reset`. The fallback keeps a fresh partition
    from replaying the retention window when its start could not be pinned,
    at the price of the old behaviour (an offset that goes out of range
    mid-run follows `auto.offset.reset`) until the next start.

    Bails gracefully on per-partition errors (logs and continues) and on the
    overall commit (logs warning).
    """
    if not partitions:
        return cfg.auto_offset_reset

    tps = [TopicPartition(cfg.topic, p) for p in partitions]
    try:
        committed = consumer.committed(tps, timeout=_RECOVERY_TIMEOUT_S)
    except KafkaException:
        log.warning("Skipping stale-offset recovery: failed to query committed offsets", exc_info=True)
        return cfg.auto_offset_reset

    # Split partitions: committed ones need the stale check, fresh ones
    # (OFFSET_INVALID) skip recovery but still need watermarks so
    # _seed_startup_gauges can seed their lag from the reset target.
    # Excluding them here left every fresh partition without a gauge for
    # the whole pod lifetime (PostHog/millpond#133).
    needs_watermark: list[TopicPartition] = []
    fresh: list[TopicPartition] = []
    n_error = 0
    for tp in committed:
        if tp.error is not None:
            log.warning(
                "Stale-offset recovery: committed() returned error for %s [%d]: %s",
                tp.topic,
                tp.partition,
                tp.error,
            )
            n_error += 1
            continue
        if tp.offset == OFFSET_INVALID:
            fresh.append(tp)
            continue
        needs_watermark.append(tp)
    n_fresh = len(fresh)

    admin = AdminClient(_base_kafka_config(cfg))
    # `high` may be committed below as a start position, so it must be the
    # offset the assigned consumer would itself resolve "latest" to.
    watermarks = query_watermarks(
        admin,
        [TopicPartition(tp.topic, tp.partition) for tp in needs_watermark + fresh],
        isolation_level=_consumer_isolation_level(cfg),
    )

    to_recover: list[TopicPartition] = []
    skipped_by_partition: dict[int, int] = {}
    n_in_retention = 0
    n_no_watermark = 0
    for tp in needs_watermark:
        if tp.partition not in watermarks:
            n_no_watermark += 1
            continue
        low, high = watermarks[tp.partition]
        if tp.offset > high:
            # Committed past the end of the log: the log was truncated (unclean
            # leader election) or the topic recreated. The first fetch would go
            # out of range, and with auto.offset.reset=earliest librdkafka
            # would replay the whole retained window as duplicates. Nothing
            # past `high` exists to lose, so resume at the end.
            log.error(
                "Committed offset beyond the log end on %s [%d]: committed=%d, low=%d, high=%d, recovering to %d",
                tp.topic,
                tp.partition,
                tp.offset,
                low,
                high,
                high,
            )
            to_recover.append(TopicPartition(tp.topic, tp.partition, high))
            continue
        if tp.offset >= low:
            n_in_retention += 1
            continue
        # Stale: records at tp.offset are gone from the broker. Commit the
        # stale-offset target so OFFSET_STORED resolves to something in-range.
        # Per-partition ERROR, because records are lost: an operator can see
        # exactly which partition recovered, from where, and how many.
        target = high if cfg.stale_offset_reset == "latest" else low
        skipped = target - tp.offset
        skipped_by_partition[tp.partition] = skipped
        log.error(
            "Stale committed offset on %s [%d]: committed=%d, low=%d, high=%d, recovering to %d (%s); "
            "%d record(s) are skipped and never written",
            tp.topic,
            tp.partition,
            tp.offset,
            low,
            high,
            target,
            cfg.stale_offset_reset,
            skipped,
        )
        to_recover.append(TopicPartition(tp.topic, tp.partition, target))

    # Pin the start of never-committed partitions, so that no assigned
    # partition depends on librdkafka's reset for "no committed offset".
    # Only needed when the policies differ.
    to_pin: list[TopicPartition] = []
    if cfg.auto_offset_reset != cfg.stale_offset_reset:
        for tp in fresh:
            if tp.partition not in watermarks:
                continue
            low, high = watermarks[tp.partition]
            to_pin.append(TopicPartition(tp.topic, tp.partition, high if cfg.auto_offset_reset == "latest" else low))

    if to_recover:
        log.info(
            "Recovering %d stale committed offsets (target=%s, fresh=%d, in_retention=%d, errored=%d, no_watermark=%d)",
            len(to_recover),
            cfg.stale_offset_reset,
            n_fresh,
            n_in_retention,
            n_error,
            n_no_watermark,
        )
    else:
        log.info(
            "Committed offsets healthy at startup (fresh=%d, in_retention=%d, errored=%d, no_watermark=%d)",
            n_fresh,
            n_in_retention,
            n_error,
            n_no_watermark,
        )

    # Only offsets the coordinator confirmed count as committed. A synchronous
    # commit can return without raising and still carry a per-partition error
    # (a partition the coordinator has not learned about yet, for one).
    confirmed: list[TopicPartition] = []
    if to_recover or to_pin:
        if to_pin:
            log.info("Pinning %d never-committed partition(s) to the %s offset", len(to_pin), cfg.auto_offset_reset)
        requested = to_recover + to_pin
        try:
            result = consumer.commit(offsets=requested, asynchronous=False)
        except KafkaException:
            log.warning(
                "Failed to commit recovered offsets; auto.offset.reset fallback still applies",
                exc_info=True,
            )
        else:
            # Fail closed: a partition counts only if the result names it
            # without an error.
            outcome = {tp.partition: tp.error for tp in result or []}
            for tp in requested:
                if tp.partition not in outcome:
                    log.warning("Recovery commit returned no result for %s [%d]", cfg.topic, tp.partition)
                elif outcome[tp.partition] is not None:
                    log.warning(
                        "Recovery commit rejected for %s [%d]: %s", cfg.topic, tp.partition, outcome[tp.partition]
                    )
                else:
                    confirmed.append(tp)
        # Counted only once the commit is durable: a failed commit leaves the
        # stale offset in place, and the next start counts it again.
        n_skipped = sum(skipped_by_partition.get(tp.partition, 0) for tp in confirmed)
        if n_skipped > 0:
            metrics.records_skipped_total.labels(reason="offset_out_of_retention").inc(n_skipped)

    # Seed gauges unconditionally so the dashboard isn't haunted by stale
    # values from prior pod runs. See _seed_startup_gauges docstring.
    _seed_startup_gauges(cfg, committed, watermarks, confirmed)

    if cfg.auto_offset_reset == cfg.stale_offset_reset:
        return cfg.auto_offset_reset
    # Every assigned partition must be accounted for: in retention, recovered
    # or pinned. Anything else (an errored or missing committed() entry, no
    # watermark) may be a partition with no committed offset.
    n_unpinned = len(partitions) - (n_in_retention + len(confirmed))
    if n_unpinned:
        log.warning(
            "Not every assigned partition holds a known committed offset (unaccounted=%d); "
            "an offset that goes out of range while this pod runs follows auto.offset.reset=%s, not %s",
            n_unpinned,
            cfg.auto_offset_reset,
            cfg.stale_offset_reset,
        )
        return cfg.auto_offset_reset
    return cfg.stale_offset_reset


def make_admin_client(cfg: Config) -> AdminClient:
    """AdminClient for batched watermark queries. Startup recovery and the
    periodic lag sample in main.py share this construction."""
    return AdminClient(_base_kafka_config(cfg))


def _seed_startup_gauges(
    cfg: Config,
    committed: list,
    watermarks: dict[int, tuple[int, int]],
    recovered: list[TopicPartition],
) -> None:
    """Set `millpond_consumer_lag` and `millpond_last_committed_offset` for every
    assigned partition with a known position so the dashboard isn't haunted by
    stale gauge values from prior pod runs.

    main.py's _flush only sets these gauges for partitions that delivered
    messages in *this* pod's lifetime, and the periodic lag sample fills in
    idle ones. Without seeding, the gauges retain whatever previous pods
    last set until the first sample — which for the stale-offset case is an inflated lag value that
    keeps showing on the dashboard well after recovery has fixed
    __consumer_offsets. Seed here so the gauges read truth at startup.

    For each partition with a known [low, high]:
      - Just recovered → position = recovered target (lag is 0 for "latest"
        policy, high-low for "earliest").
      - In retention (committed offset valid + within range) → position =
        committed offset.
      - Fresh (OFFSET_INVALID), errored committed, or stale-but-not-recovered
        (recovery commit failed) → position = the auto.offset.reset target.
        That's where OFFSET_STORED resolves to via librdkafka's fallback on
        first fetch, so seeding to it matches what the next delivery will
        confirm.

    Partitions without a watermark are skipped — we can't compute lag without
    `high`, and we shouldn't overwrite the gauge with a wrong value.
    """
    recovered_by_partition = {tp.partition: tp.offset for tp in recovered}
    committed_by_partition = {tp.partition: tp for tp in committed}

    n_seeded = 0
    for partition_id, (low, high) in watermarks.items():
        if partition_id in recovered_by_partition:
            position = recovered_by_partition[partition_id]
        else:
            tp = committed_by_partition.get(partition_id)
            if tp is not None and tp.error is None and tp.offset != OFFSET_INVALID and tp.offset >= low:
                position = tp.offset
            else:
                # Fresh, errored, or stale-but-not-recovered: use the
                # auto.offset.reset target librdkafka will seek to.
                position = high if cfg.auto_offset_reset == "latest" else low

        metrics.consumer_lag.labels(partition=str(partition_id)).set(high - position)
        metrics.last_committed_offset.labels(partition=str(partition_id)).set(position)
        n_seeded += 1

    if n_seeded:
        log.info("Seeded startup lag/offset gauges for %d partitions", n_seeded)


def create(cfg: Config) -> Consumer:
    """Create and configure the Kafka consumer with static partition assignment."""
    partition_count = discover_partition_count(cfg)
    my_partitions = compute_assignment(partition_count, cfg.replica_count, cfg.ordinal)

    if not my_partitions:
        raise RuntimeError(
            f"No partitions assigned to ordinal {cfg.ordinal} "
            f"(partition_count={partition_count}, replica_count={cfg.replica_count})"
        )

    log.info("Assigned partitions: %s", my_partitions)

    # Recover stale committed offsets BEFORE the real consumer exists: the
    # recovery decides which `auto.offset.reset` librdkafka gets, and that
    # cannot change after construction. A short-lived consumer in the same
    # group reads and commits the offsets; it is never assigned a partition.
    # Without the recovery, quiet partitions whose committed offset is below
    # the broker's log-start-offset stay logging `offset_out_of_range` on
    # every restart and report misleading lag in millpond_consumer_lag.
    recovery_consumer = Consumer({**_base_kafka_config(cfg), "group.id": cfg.group_id, "enable.auto.commit": False})
    try:
        offset_reset = _recover_stale_committed_offsets(recovery_consumer, cfg, my_partitions)
    finally:
        recovery_consumer.close()

    consumer_config = {
        **_base_kafka_config(cfg),
        "group.id": cfg.group_id,
        # Fires when an offset goes out of range while the pod runs, and for a
        # partition with no committed offset. `offset_reset` is the stale
        # policy only when the recovery left no partition of the second kind.
        "auto.offset.reset": offset_reset,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "fetch.min.bytes": cfg.fetch_min_bytes,
        "fetch.wait.max.ms": cfg.fetch_max_wait_ms,
        "max.poll.interval.ms": 600000,  # 10 min — accommodates long S3 flushes
        "statistics.interval.ms": cfg.stats_interval_ms,
        "stats_cb": _on_stats,
    }
    # Default to 16MB per partition to bound librdkafka internal memory.
    # Allow override via KAFKA_CONSUMER_QUEUED_MAX_MESSAGES_KBYTES.
    consumer_config.setdefault("queued.max.messages.kbytes", 16384)

    consumer = Consumer(consumer_config)

    # OFFSET_STORED: resume from committed offset in __consumer_offsets.
    # A partition with no committed offset starts at cfg.auto_offset_reset —
    # set this to "latest" for fresh NRT consumers so they don't replay the
    # entire retention window before catching up. The recovery above pins
    # that start; if it could not, librdkafka applies the same policy.
    # Critical for replica count changes — new pods must resume from offsets
    # committed by whichever pod previously owned each partition.
    consumer.assign([TopicPartition(cfg.topic, p, OFFSET_STORED) for p in my_partitions])
    return consumer
