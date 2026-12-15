import os
from unittest.mock import patch

import pytest

from millpond.config import _parse_ordinal, load


class TestParseOrdinal:
    def test_standard_statefulset(self):
        assert _parse_ordinal("millpond-events-3") == 3

    def test_zero(self):
        assert _parse_ordinal("millpond-events-0") == 0

    def test_docker_compose(self):
        assert _parse_ordinal("millpond-test-1") == 1

    def test_multi_digit(self):
        assert _parse_ordinal("millpond-events-42") == 42

    def test_no_ordinal(self):
        with pytest.raises(ValueError, match="Cannot parse ordinal"):
            _parse_ordinal("millpond-events")

    def test_empty(self):
        with pytest.raises(ValueError, match="Cannot parse ordinal"):
            _parse_ordinal("")


class TestLoad:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "4")
        monkeypatch.setenv("POD_NAME", "millpond-events-2")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    def test_loads(self):
        cfg = load()
        assert cfg.topic == "test-topic"
        assert cfg.ordinal == 2
        assert cfg.replica_count == 4
        assert cfg.group_id == "millpond-test-topic-events"

    def test_custom_group_id(self, monkeypatch):
        monkeypatch.setenv("GROUP_ID", "custom-group")
        cfg = load()
        assert cfg.group_id == "custom-group"

    def test_defaults(self):
        cfg = load()
        assert cfg.flush_size == 104857600
        assert cfg.flush_interval_ms == 60000
        assert cfg.fetch_min_bytes == 1048576
        assert cfg.fetch_max_wait_ms == 500
        assert cfg.consume_batch_size == 1000
        assert cfg.stats_interval_ms == 5000
        assert cfg.auto_offset_reset == "earliest"
        # PostHog Logs export: off by default.
        assert cfg.posthog_project_token is None
        assert cfg.posthog_logs_endpoint == "https://us.i.posthog.com/i/v1/logs"
        assert cfg.service_namespace == "millpond"
        assert cfg.service_instance_id is None

    @staticmethod
    def _enable_hoglake(monkeypatch):
        monkeypatch.setenv("MILLPOND_DESTINATION", "hoglake")
        monkeypatch.setenv("HOGLAKE_URL", "http://localhost:28080")
        monkeypatch.setenv("HOGLAKE_CATALOG", "millpond")
        monkeypatch.setenv("HOGLAKE_NAMESPACE", "analytics")
        monkeypatch.setenv("HOGLAKE_TABLE", "events_raw")
        monkeypatch.setenv("HOGLAKE_S3_ACCESS_KEY", "ak")
        monkeypatch.setenv("HOGLAKE_S3_SECRET_KEY", "sk")

    def test_staged_defaults_off(self):
        cfg = load()
        assert cfg.clock_receipts_dsn is None

    def test_clock_receipts_dsn_requires_hoglake_destination(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        with pytest.raises(RuntimeError, match="hoglake"):
            load()

    def test_staged_rejects_filters(self, monkeypatch):
        self._enable_hoglake(monkeypatch)
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "1")
        with pytest.raises(RuntimeError, match="record filters"):
            load()

    def test_staged_env_loads(self, monkeypatch):
        self._enable_hoglake(monkeypatch)
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", "/var/lib/millpond/recovery.db")
        cfg = load()
        assert cfg.clock_receipts_dsn == "postgresql://readonly/db"

    def test_staged_requires_durable_recovery(self, monkeypatch):
        self._enable_hoglake(monkeypatch)
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        with pytest.raises(RuntimeError, match="MILLPOND_RECOVERY_STATE_PATH"):
            load()

    @pytest.mark.parametrize(
        ("typed", "defaults"),
        [
            ("INSERTED_AT:timestamptz", "INSERTED_AT=1970-01-01 00:00:00"),
            ("_SOURCE_INSERTED_AT_VERSION:bigint", "_SOURCE_INSERTED_AT_VERSION=1"),
        ],
    )
    def test_staged_rejects_receipt_column_defaults_case_insensitively(self, monkeypatch, typed, defaults):
        self._enable_hoglake(monkeypatch)
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", "/var/lib/millpond/recovery.db")
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", typed)
        monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", defaults)
        with pytest.raises(RuntimeError, match="receipt-owned column"):
            load()

    @pytest.mark.parametrize(
        ("typed", "defaults"),
        [
            ("COPY_ID:varchar", "COPY_ID=fallback"),
            ("TEAM_ID:bigint", "TEAM_ID=7"),
            ("source_id:varchar", "source_id=fallback"),
        ],
    )
    def test_staged_rejects_identity_column_defaults_case_insensitively(self, monkeypatch, typed, defaults):
        self._enable_hoglake(monkeypatch)
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", "/var/lib/millpond/recovery.db")
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", typed)
        monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", defaults)
        with pytest.raises(RuntimeError, match="staged identity column"):
            load()

    @pytest.mark.parametrize(
        "typed",
        [
            "copy_id:uuid",
            "source_id:uuid",
            "team_id:varchar",
            "COPY_ID:uuid",
            "Source_ID:bigint",
        ],
    )
    def test_staged_rejects_incompatible_identity_type_pins(self, monkeypatch, typed):
        self._enable_hoglake(monkeypatch)
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", "/var/lib/millpond/recovery.db")
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", typed)
        with pytest.raises(RuntimeError, match="staged identity column"):
            load()

    def test_staged_allows_compatible_identity_type_pins(self, monkeypatch):
        self._enable_hoglake(monkeypatch)
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("MILLPOND_CLOCK_RECEIPTS_DSN", "postgresql://readonly/db")
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", "/var/lib/millpond/recovery.db")
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "team_id:bigint,source_id:varchar,copy_id:varchar")
        cfg = load()
        assert cfg.typed_columns == (
            ("team_id", "bigint"),
            ("source_id", "varchar"),
            ("copy_id", "varchar"),
        )

    def test_http_port_default(self):
        # The health/metrics port lives on Config with every other knob —
        # server.start() no longer reads the environment behind config's back.
        assert load().http_port == 8000

    def test_http_port_env_override(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_HTTP_PORT", "28000")
        assert load().http_port == 28000

    def test_http_port_non_numeric_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_HTTP_PORT", "eight thousand")
        with pytest.raises((RuntimeError, ValueError)):
            load()

    def test_group_id_default_unchanged_for_ducklake(self):
        # Deliberately NOT prefixed with the destination: every deployed
        # DuckLake pipeline stores its offsets under this exact group id,
        # and changing it would replay the whole retention window.
        assert load().group_id == "millpond-test-topic-events"

    def test_posthog_otlp_env_overrides(self, monkeypatch):
        monkeypatch.setenv("POSTHOG_PROJECT_TOKEN", "phc_test")
        monkeypatch.setenv("POSTHOG_LOGS_ENDPOINT", "https://eu.i.posthog.com/i/v1/logs")
        monkeypatch.setenv("MILLPOND_SERVICE_NAMESPACE", "my-ns")
        monkeypatch.setenv("MILLPOND_SERVICE_INSTANCE_ID", "events")
        cfg = load()
        assert cfg.posthog_project_token == "phc_test"
        assert cfg.posthog_logs_endpoint == "https://eu.i.posthog.com/i/v1/logs"
        assert cfg.service_namespace == "my-ns"
        assert cfg.service_instance_id == "events"

    def test_ordinal_exceeds_replica_count(self, monkeypatch):
        monkeypatch.setenv("POD_NAME", "millpond-events-5")
        with pytest.raises(RuntimeError, match="Ordinal 5 >= REPLICA_COUNT 4"):
            load()

    def test_missing_required(self, monkeypatch):
        monkeypatch.delenv("KAFKA_TOPIC")
        with pytest.raises(RuntimeError, match="KAFKA_TOPIC"):
            load()

    def test_unsafe_table_name_rejected(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_TABLE", "events; DROP TABLE x")
        with pytest.raises(RuntimeError, match="unsafe characters"):
            load()

    def test_table_name_with_sql_injection(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_TABLE", "x--")
        with pytest.raises(RuntimeError, match="unsafe characters"):
            load()

    def test_valid_table_names(self, monkeypatch):
        for name in ["events", "my_table", "_private", "Events123"]:
            monkeypatch.setenv("DUCKLAKE_TABLE", name)
            cfg = load()
            assert cfg.ducklake_table == name

    def test_ducklake_schema_default_main(self):
        # When DUCKLAKE_SCHEMA is unset, fall back to DuckDB's default
        # schema so existing deployments keep writing the same path.
        cfg = load()
        assert cfg.ducklake_schema == "main"

    def test_ducklake_schema_empty_string_treated_as_main(self, monkeypatch):
        # Helm-template gotcha: unset values render as "" rather than
        # being absent. Treat empty/whitespace as fall-back to default
        # rather than raising — symmetric with DUCKLAKE_PARTITION_BY.
        monkeypatch.setenv("DUCKLAKE_SCHEMA", "")
        cfg = load()
        assert cfg.ducklake_schema == "main"

    def test_ducklake_schema_explicit_value(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_SCHEMA", "posthog")
        cfg = load()
        assert cfg.ducklake_schema == "posthog"

    def test_ducklake_schema_unsafe_rejected(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_SCHEMA", "posthog; DROP TABLE x")
        with pytest.raises(RuntimeError, match="DUCKLAKE_SCHEMA.*unsafe characters"):
            load()

    def test_ducklake_max_retry_count_default_100(self):
        # DuckLake's own default is 10; we bump to 100 to absorb
        # snapshot-id allocation contention from multi-writer deployments
        # (see PR description). Lock the default so a future env-loader
        # refactor doesn't silently regress concurrency behaviour.
        cfg = load()
        assert cfg.ducklake_max_retry_count == 100

    def test_ducklake_max_retry_count_explicit_value(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_MAX_RETRY_COUNT", "250")
        cfg = load()
        assert cfg.ducklake_max_retry_count == 250

    def test_ducklake_max_retry_count_zero_rejected(self, monkeypatch):
        # 0 disables retries entirely — under multi-writer load it
        # degenerates straight to the PK-collision failure mode we're
        # raising the default to avoid. Refuse loudly rather than accept.
        monkeypatch.setenv("DUCKLAKE_MAX_RETRY_COUNT", "0")
        with pytest.raises(RuntimeError, match="DUCKLAKE_MAX_RETRY_COUNT.*positive integer"):
            load()

    def test_ducklake_max_retry_count_negative_rejected(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_MAX_RETRY_COUNT", "-5")
        with pytest.raises(RuntimeError, match="DUCKLAKE_MAX_RETRY_COUNT.*positive integer"):
            load()

    def test_ducklake_retry_wait_defaults_to_a_flat_250ms(self):
        # DuckLake's own 1.5x backoff is uncapped: retry 22 alone sleeps
        # ~8 min, past the liveness deadline (the prod ws-events hangs).
        cfg = load()
        assert cfg.ducklake_retry_wait_ms == 250
        assert cfg.ducklake_retry_backoff == 1.0

    def test_ducklake_retry_knobs_explicit_values(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_RETRY_WAIT_MS", "50")
        monkeypatch.setenv("DUCKLAKE_RETRY_BACKOFF", "1.05")
        cfg = load()
        assert cfg.ducklake_retry_wait_ms == 50
        assert cfg.ducklake_retry_backoff == 1.05

    @pytest.mark.parametrize(("var", "value"), [("DUCKLAKE_RETRY_WAIT_MS", "0"), ("DUCKLAKE_RETRY_BACKOFF", "0.9")])
    def test_ducklake_retry_knobs_out_of_range_rejected(self, monkeypatch, var, value):
        monkeypatch.setenv(var, value)
        with pytest.raises(RuntimeError, match=var):
            load()

    def test_duckdbs_default_backoff_is_refused(self, monkeypatch):
        # 100 retries at DuckLake's own 100 ms x 1.5^n: the config that
        # hung prod. Refused at load, not discovered by a SIGKILL.
        monkeypatch.setenv("DUCKLAKE_RETRY_WAIT_MS", "100")
        monkeypatch.setenv("DUCKLAKE_RETRY_BACKOFF", "1.5")
        with pytest.raises(RuntimeError, match="liveness deadline"):
            load()

    def test_the_ducklake_defaults_fit_inside_the_liveness_budget(self):
        from millpond.config import _LIVENESS_BUDGET_S, _ducklake_worst_case_flush_s

        cfg = load()
        worst = _ducklake_worst_case_flush_s(
            cfg.ducklake_max_retry_count, cfg.ducklake_retry_wait_ms, cfg.ducklake_retry_backoff
        )
        # 3 outer attempts x 100 x 250 ms + the outer ladder: ~79 s.
        assert worst <= _LIVENESS_BUDGET_S - 120.0

    def test_the_ducklake_model_prices_the_inner_ladder_per_outer_attempt(self):
        from millpond.config import _ducklake_worst_case_flush_s

        flat = _ducklake_worst_case_flush_s(10, 1000, 1.0)
        assert flat - _ducklake_worst_case_flush_s(9, 1000, 1.0) == pytest.approx(3.0)
        assert _ducklake_worst_case_flush_s(10, 1000, 1.5) > flat

    def test_partition_by_default_none(self):
        cfg = load()
        assert cfg.partition_by is None

    def test_partition_by_set(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_PARTITION_BY", "year(timestamp),month(timestamp)")
        cfg = load()
        assert cfg.partition_by == "year(timestamp),month(timestamp)"

    def test_partition_by_valid_expressions(self, monkeypatch):
        for expr in [
            "region",
            "year(ts)",
            "year(ts),month(ts),day(ts),hour(ts)",
            "year(created_at), month(created_at)",
            "team_id,year(timestamp)",
        ]:
            monkeypatch.setenv("DUCKLAKE_PARTITION_BY", expr)
            cfg = load()
            assert cfg.partition_by == expr

    def test_partition_by_sql_injection_rejected(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_PARTITION_BY", "year(ts); DROP TABLE x")
        with pytest.raises(RuntimeError, match="unsafe"):
            load()

    def test_partition_by_empty_string_treated_as_none(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_PARTITION_BY", "")
        cfg = load()
        assert cfg.partition_by is None

    def test_kafka_consumer_overrides(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_SECURITY_PROTOCOL", "SASL_SSL")
        monkeypatch.setenv("KAFKA_CONSUMER_SASL_MECHANISMS", "PLAIN")
        monkeypatch.setenv("KAFKA_CONSUMER_SASL_USERNAME", "user1")
        cfg = load()
        overrides = dict(cfg.kafka_config_overrides)
        assert overrides["security.protocol"] == "SASL_SSL"
        assert overrides["sasl.mechanisms"] == "PLAIN"
        assert overrides["sasl.username"] == "user1"

    def test_kafka_consumer_overrides_default_empty(self):
        cfg = load()
        assert cfg.kafka_config_overrides == ()

    def test_auto_offset_reset_latest(self, monkeypatch):
        monkeypatch.setenv("KAFKA_AUTO_OFFSET_RESET", "latest")
        cfg = load()
        assert cfg.auto_offset_reset == "latest"

    def test_auto_offset_reset_is_case_and_whitespace_insensitive(self, monkeypatch):
        monkeypatch.setenv("KAFKA_AUTO_OFFSET_RESET", "  LATEST ")
        cfg = load()
        assert cfg.auto_offset_reset == "latest"

    def test_auto_offset_reset_invalid_rejected(self, monkeypatch):
        monkeypatch.setenv("KAFKA_AUTO_OFFSET_RESET", "error")
        with pytest.raises(RuntimeError, match="KAFKA_AUTO_OFFSET_RESET"):
            load()

    def test_auto_offset_reset_empty_string_rejected(self, monkeypatch):
        """Empty string fails validation rather than falling back to default.

        Fail-loud matches the rest of the validation philosophy in this file —
        an unintentionally-empty env var (e.g. unset chart value rendering as
        "") is a config bug, not a silent default trigger."""
        monkeypatch.setenv("KAFKA_AUTO_OFFSET_RESET", "")
        with pytest.raises(RuntimeError, match="KAFKA_AUTO_OFFSET_RESET"):
            load()

    def test_auto_offset_reset_collision_with_kafka_consumer_passthrough(self, monkeypatch):
        """KAFKA_CONSUMER_AUTO_OFFSET_RESET would silently lose to the explicit
        cfg.auto_offset_reset write in consumer.create(); refuse the ambiguity."""
        monkeypatch.setenv("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "latest")
        with pytest.raises(RuntimeError, match="KAFKA_CONSUMER_AUTO_OFFSET_RESET is not honored"):
            load()

    def test_table_label(self):
        cfg = load()
        assert cfg.table_label == "events"


class TestLoadDestinationValidation:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "4")
        monkeypatch.setenv("POD_NAME", "millpond-events-2")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    @pytest.mark.parametrize("raw", ["iceberg", "icebox", "snowflake"])
    def test_removed_destination_raises(self, raw, monkeypatch):
        # The iceberg/icebox sinks were removed (tag: final-iceberg). A pod
        # deployed with stale config must fail at startup, loudly.
        monkeypatch.setenv("MILLPOND_DESTINATION", raw)
        with pytest.raises(RuntimeError, match="MILLPOND_DESTINATION"):
            load()

    @pytest.mark.parametrize("raw", ["DUCKLAKE", "DuckLake", "ducklake", "DuckLAKE", "  ducklake  "])
    def test_ducklake_destination_accepted_any_casing(self, raw, monkeypatch):
        # `.strip().lower()` in load() accepts any casing/whitespace
        # operators might helm-template in.
        monkeypatch.setenv("MILLPOND_DESTINATION", raw)
        cfg = load()
        assert cfg.table_label == "events"

    @pytest.mark.parametrize("raw", ["", "   "])
    def test_destination_empty_string_defaults_to_ducklake(self, raw, monkeypatch):
        # Common helm-template gotcha: unset variable renders as "" rather
        # than being absent. Treat empty/whitespace as fall-back to default.
        monkeypatch.setenv("MILLPOND_DESTINATION", raw)
        cfg = load()
        assert cfg.table_label == "events"

    def test_stray_iceberg_env_vars_ignored(self, monkeypatch):
        # Stray ICEBERG_* from a pre-removal deployment should not affect
        # a DuckLake deployment.
        monkeypatch.setenv("ICEBERG_TABLE", "ice_events")
        monkeypatch.setenv("ICEBERG_NAMESPACE", "millpond")
        cfg = load()
        assert cfg.table_label == "events"


class TestFilterConfig:
    """MILLPOND_FILTER_{KEEP,DROP}_FIELD_NAME + MILLPOND_FILTER_VALUES."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        # Minimal valid DuckLake config — the filter feature is destination-agnostic.
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    def test_unset_yields_none(self):
        cfg = load()
        assert cfg.filter_keep_field is None
        assert cfg.filter_drop_field is None
        assert cfg.filter_values is None

    def test_int_allowlist_parsed_as_ints(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "2,4,1956,69")
        cfg = load()
        assert cfg.filter_keep_field == "team_id"
        assert cfg.filter_values == (2, 4, 1956, 69)
        # Homogeneous int tuple — every element must be int.
        assert all(isinstance(v, int) for v in cfg.filter_values)

    def test_string_allowlist_parsed_as_strings(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "region")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "us-east-1,us-west-2,eu-central-1")
        cfg = load()
        assert cfg.filter_keep_field == "region"
        assert cfg.filter_values == ("us-east-1", "us-west-2", "eu-central-1")

    def test_mixed_int_and_string_falls_back_to_string(self, monkeypatch):
        # Once any token fails int parsing, the *whole* tuple is strings.
        # This is the deterministic-typing contract — the apply code
        # branches on the first element's type and would mis-handle a
        # silently mixed tuple.
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "2,foo,4")
        cfg = load()
        assert cfg.filter_values == ("2", "foo", "4")

    def test_whitespace_around_values_is_trimmed(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "  2 , 4  ,1956,  69  ")
        cfg = load()
        assert cfg.filter_values == (2, 4, 1956, 69)

    def test_empty_tokens_are_dropped(self, monkeypatch):
        # Trailing commas / repeated commas are common operator slips;
        # drop empty tokens rather than fail loudly on them.
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "2,,4,")
        cfg = load()
        assert cfg.filter_values == (2, 4)

    def test_negative_ints_parsed(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "-1,0,42")
        cfg = load()
        assert cfg.filter_values == (-1, 0, 42)

    def test_keep_field_without_values_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER_VALUES"):
            load()

    def test_values_without_field_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "1,2,3")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER_VALUES"):
            load()

    def test_drop_alone_parsed(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_DROP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_DROP_VALUES", "47074")
        cfg = load()
        assert cfg.filter_drop_field == "team_id"
        assert cfg.filter_drop_values == (47074,)
        assert cfg.filter_keep_field is None
        assert cfg.filter_values is None

    def test_keep_and_drop_compose(self, monkeypatch):
        # The load-shedding case this exists for: CP-driven keep-filter
        # stays authoritative while an operator blacklist subtracts one
        # tenant. Each direction pairs with its OWN values var.
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "1,2,47074")
        monkeypatch.setenv("MILLPOND_FILTER_DROP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_DROP_VALUES", "47074")
        cfg = load()
        assert cfg.filter_keep_field == "team_id"
        assert cfg.filter_values == (1, 2, 47074)
        assert cfg.filter_drop_field == "team_id"
        assert cfg.filter_drop_values == (47074,)

    def test_drop_field_without_drop_values_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_DROP_FIELD_NAME", "team_id")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER_DROP_VALUES"):
            load()

    def test_drop_values_without_drop_field_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_DROP_VALUES", "1,2")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER_DROP_VALUES"):
            load()

    def test_drop_does_not_pair_with_keep_values(self, monkeypatch):
        # The original reservation shared MILLPOND_FILTER_VALUES; the
        # implementation deliberately does not — a drop field with only
        # the keep-values var set is half-configured and must refuse.
        monkeypatch.setenv("MILLPOND_FILTER_DROP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "1,2")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER"):
            load()

    def test_unsafe_drop_field_name_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_DROP_FIELD_NAME", "team_id; DROP TABLE x")
        monkeypatch.setenv("MILLPOND_FILTER_DROP_VALUES", "1")
        with pytest.raises(RuntimeError, match="unsafe characters"):
            load()

    def test_unsafe_field_name_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id; DROP TABLE x")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "1")
        with pytest.raises(RuntimeError, match="unsafe characters"):
            load()

    def test_whitespace_only_field_name_treated_as_unset(self, monkeypatch):
        # Symmetric with how DESTINATION handles whitespace — operator
        # rendering glitches shouldn't enable a filter accidentally.
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "   ")
        cfg = load()
        assert cfg.filter_keep_field is None
        assert cfg.filter_values is None

    def test_values_only_whitespace_treated_as_unset(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "   ")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER_VALUES"):
            load()


class TestSortByConfig:
    """MILLPOND_SORT_BY parsing and validation."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        # Minimal valid DuckLake config — sort is destination-agnostic.
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    def test_unset_yields_none(self):
        cfg = load()
        assert cfg.sort_by is None

    def test_single_field(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_SORT_BY", "team_id")
        cfg = load()
        assert cfg.sort_by == ("team_id",)

    def test_multi_field_order_preserved(self, monkeypatch):
        # Sort order is determined by tuple position, so the parsing must
        # preserve the operator-specified order verbatim.
        monkeypatch.setenv("MILLPOND_SORT_BY", "team_id,timestamp,distinct_id")
        cfg = load()
        assert cfg.sort_by == ("team_id", "timestamp", "distinct_id")

    def test_whitespace_around_fields_trimmed(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_SORT_BY", "  team_id ,  timestamp  ")
        cfg = load()
        assert cfg.sort_by == ("team_id", "timestamp")

    def test_empty_tokens_dropped(self, monkeypatch):
        # Trailing commas / doubled commas are common operator slips —
        # drop them rather than fail loudly.
        monkeypatch.setenv("MILLPOND_SORT_BY", "team_id,,timestamp,")
        cfg = load()
        assert cfg.sort_by == ("team_id", "timestamp")

    def test_whitespace_only_value_yields_none(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_SORT_BY", "   ")
        cfg = load()
        assert cfg.sort_by is None

    def test_unsafe_field_name_rejected(self, monkeypatch):
        # Identifier safety pattern is enforced at config-load — keeps a
        # SQL-injection-flavoured config from surfacing only under load.
        monkeypatch.setenv("MILLPOND_SORT_BY", "team_id, foo; DROP TABLE x")
        with pytest.raises(RuntimeError, match="unsafe characters"):
            load()

    def test_log_says_ascending(self, monkeypatch, caplog):
        # The log line should make the (currently fixed) direction
        # explicit so operators understand what they configured.
        import logging

        monkeypatch.setenv("MILLPOND_SORT_BY", "team_id,timestamp")
        with caplog.at_level(logging.INFO, logger="millpond.config"):
            load()
        msgs = [r.message for r in caplog.records]
        assert any("Sort by: team_id, timestamp (ascending)" in m for m in msgs)


class TestTypedColumnsConfig:
    """MILLPOND_TYPED_COLUMNS parsing and validation."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    def test_unset_yields_none(self):
        cfg = load()
        assert cfg.typed_columns is None

    def test_single_pair(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "timestamp:timestamptz")
        cfg = load()
        assert cfg.typed_columns == (("timestamp", "timestamptz"),)

    def test_events_column_set_with_project_id(self, monkeypatch):
        # The full re-point set: 8 TIMESTAMPTZ columns + project_id BIGINT.
        spec = "timestamp:timestamptz,created_at:timestamptz,project_id:bigint"
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", spec)
        cfg = load()
        assert cfg.typed_columns == (
            ("timestamp", "timestamptz"),
            ("created_at", "timestamptz"),
            ("project_id", "bigint"),
        )

    def test_type_name_lowercased_and_whitespace_trimmed(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", " timestamp : TIMESTAMPTZ , , project_id:BigInt ,")
        cfg = load()
        assert cfg.typed_columns == (("timestamp", "timestamptz"), ("project_id", "bigint"))

    def test_order_preserved(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "b:bigint,a:timestamptz")
        cfg = load()
        assert cfg.typed_columns == (("b", "bigint"), ("a", "timestamptz"))

    def test_duplicate_same_type_deduped(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "timestamp:timestamptz,timestamp:timestamptz")
        cfg = load()
        assert cfg.typed_columns == (("timestamp", "timestamptz"),)

    def test_duplicate_conflicting_type_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "x:bigint,x:timestamptz")
        with pytest.raises(RuntimeError, match="both"):
            load()

    def test_whitespace_only_value_yields_none(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "   ")
        cfg = load()
        assert cfg.typed_columns is None

    def test_missing_colon_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "timestamp")
        with pytest.raises(RuntimeError, match="must be 'column:type'"):
            load()

    def test_unknown_type_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "timestamp:datetime")
        with pytest.raises(RuntimeError, match="must be one of"):
            load()

    def test_unsafe_column_name_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "foo; DROP TABLE x:bigint")
        with pytest.raises(RuntimeError, match="unsafe characters"):
            load()

    def test_uuid_accepted_on_ducklake(self, monkeypatch):
        # The uuid target carries no destination restriction: `pa.uuid()` lands
        # as a native DuckDB `UUID` column, so there is nothing for the loader
        # to refuse. The rule is pinned as a test because the obvious
        # alternative wire form (`pa.binary(16)`) would have made it a BLOB and
        # forced a ducklake refusal here instead.
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "uuid:uuid,person_id:uuid")
        cfg = load()
        assert cfg.destination == "ducklake"
        assert cfg.typed_columns == (("uuid", "uuid"), ("person_id", "uuid"))

    def test_uuid_accepted_on_hoglake(self, monkeypatch):
        monkeypatch.delenv("DUCKLAKE_TABLE", raising=False)
        monkeypatch.setenv("MILLPOND_DESTINATION", "hoglake")
        monkeypatch.setenv("HOGLAKE_URL", "http://localhost:28080")
        monkeypatch.setenv("HOGLAKE_CATALOG", "millpond")
        monkeypatch.setenv("HOGLAKE_NAMESPACE", "analytics")
        monkeypatch.setenv("HOGLAKE_TABLE", "events_raw")
        monkeypatch.setenv("HOGLAKE_S3_ACCESS_KEY", "ak")
        monkeypatch.setenv("HOGLAKE_S3_SECRET_KEY", "sk")
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "uuid:uuid")
        cfg = load()
        assert cfg.destination == "hoglake"
        assert cfg.typed_columns == (("uuid", "uuid"),)

    def test_events_raw_pin_set(self, monkeypatch):
        # The README's hoglake `events_raw` recipe, verbatim.
        spec = (
            "uuid:uuid,person_id:uuid,team_id:bigint,project_id:bigint,"
            "timestamp:timestamptz,created_at:timestamptz,captured_at:timestamptz,"
            "person_created_at:timestamptz"
        )
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", spec)
        cfg = load()
        assert cfg.typed_columns == (
            ("uuid", "uuid"),
            ("person_id", "uuid"),
            ("team_id", "bigint"),
            ("project_id", "bigint"),
            ("timestamp", "timestamptz"),
            ("created_at", "timestamptz"),
            ("captured_at", "timestamptz"),
            ("person_created_at", "timestamptz"),
        )

    def test_log_lists_pairs(self, monkeypatch, caplog):
        import logging

        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "timestamp:timestamptz,project_id:bigint")
        with caplog.at_level(logging.INFO, logger="millpond.config"):
            load()
        msgs = [r.message for r in caplog.records]
        assert any("Coerce typed columns: timestamp:timestamptz, project_id:bigint" in m for m in msgs)

    def test_column_defaults_parsed_by_the_pinned_type(self, monkeypatch):
        from datetime import UTC, datetime

        import pyarrow as pa

        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "historical_migration:boolean,group0_created_at:timestamptz")
        monkeypatch.setenv(
            "MILLPOND_COLUMN_DEFAULTS", " historical_migration = false , group0_created_at=1970-01-01 00:00:00,"
        )
        cfg = load()
        assert [(n, v.type, v.as_py()) for n, v in cfg.column_defaults] == [
            ("historical_migration", pa.bool_(), False),
            ("group0_created_at", pa.timestamp("us", tz="UTC"), datetime(1970, 1, 1, tzinfo=UTC)),
        ]

    def test_column_defaults_unset_yields_none(self):
        assert load().column_defaults is None

    @pytest.mark.parametrize(
        ("filter_env", "values_env"),
        [
            ("MILLPOND_FILTER_KEEP_FIELD_NAME", "MILLPOND_FILTER_VALUES"),
            ("MILLPOND_FILTER_DROP_FIELD_NAME", "MILLPOND_FILTER_DROP_VALUES"),
        ],
    )
    def test_column_defaults_refused_on_filter_field(self, monkeypatch, filter_env, values_env):
        # The fill runs before the filters: region=7 would turn absent/null
        # regions into matches and change what keep and drop write.
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "region:bigint,historical_migration:boolean")
        monkeypatch.setenv(filter_env, "region")
        monkeypatch.setenv(values_env, "7")
        monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", "historical_migration=false,region=7")
        with pytest.raises(RuntimeError, match=f"the {filter_env} column"):
            load()
        # A default on another column is fine alongside the filter.
        monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", "historical_migration=false")
        assert [n for n, _ in load().column_defaults] == ["historical_migration"]

    def test_column_defaults_refused_on_names_the_sink_discards(self, monkeypatch):
        # DuckLake derives a VARIANT companion from its source and drops one
        # from the batch, so a default on it would never be written.
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties")
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "properties_variant:varchar")
        monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", "properties_variant={}")
        with pytest.raises(RuntimeError, match="companion"):
            load()
        # Hoglake drops `_hog`-prefixed names and names over 128 characters.
        monkeypatch.delenv("MILLPOND_VARIANT_COLUMNS")
        monkeypatch.delenv("DUCKLAKE_TABLE", raising=False)
        monkeypatch.setenv("MILLPOND_DESTINATION", "hoglake")
        monkeypatch.setenv("HOGLAKE_URL", "http://localhost:28080")
        monkeypatch.setenv("HOGLAKE_CATALOG", "millpond")
        monkeypatch.setenv("HOGLAKE_NAMESPACE", "analytics")
        monkeypatch.setenv("HOGLAKE_TABLE", "events_raw")
        monkeypatch.setenv("HOGLAKE_S3_ACCESS_KEY", "ak")
        monkeypatch.setenv("HOGLAKE_S3_SECRET_KEY", "sk")
        long_name = "c" * 129
        for name in ("_hog_status", long_name):
            monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", f"{name}:varchar")
            monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", f"{name}=unknown")
            with pytest.raises(RuntimeError, match="hoglake writer drops"):
                load()
        # The events defaults themselves load on hoglake.
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "historical_migration:boolean")
        monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", "historical_migration=false")
        assert [n for n, _ in load().column_defaults] == ["historical_migration"]

    @pytest.mark.parametrize(
        ("typed", "defaults", "message"),
        [
            ("timestamp:timestamptz", "historical_migration=false", "must also be pinned"),
            ("historical_migration:boolean", "historical_migration=nope", "is not a boolean"),
            ("group0_created_at:timestamptz", "group0_created_at=yesterday", "is not a timestamptz"),
            ("uuid:uuid", "uuid=00000000-0000-0000-0000-000000000000", "takes no default"),
            ("historical_migration:boolean", "historical_migration:false", "must be 'column=value'"),
            ("historical_migration:boolean", "historical_migration=false,historical_migration=true", "twice"),
            ("_inserted_at:timestamptz", "_inserted_at=1970-01-01 00:00:00", "reserved by the ducklake sink"),
            ("month:bigint", "month=1", "reserved by the ducklake sink"),
        ],
    )
    def test_column_defaults_refused_at_startup(self, monkeypatch, typed, defaults, message):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", typed)
        monkeypatch.setenv("MILLPOND_COLUMN_DEFAULTS", defaults)
        with pytest.raises(RuntimeError, match=message):
            load()


class TestUuidFilterValuesConfig:
    """A filter field pinned `uuid` is compared on its 16 storage bytes, so
    every static filter value has to parse as a UUID. One that does not
    silently disables the filter — the keep direction drops every batch, the
    drop direction denies nothing — so it is refused at load."""

    UUID_A = "018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"
    UUID_B = "5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    def test_uuid_keep_values_accepted(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "person_id:uuid")
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "person_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", f"{self.UUID_A},{self.UUID_B}")
        cfg = load()
        assert cfg.filter_values == (self.UUID_A, self.UUID_B)

    def test_unhyphenated_keep_value_accepted(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "person_id:uuid")
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "person_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", self.UUID_A.replace("-", ""))
        assert load().filter_values == (self.UUID_A.replace("-", ""),)

    def test_non_uuid_keep_value_refused(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "person_id:uuid")
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "person_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", f"{self.UUID_A},nonsense")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER_VALUES entry 'nonsense' is not a UUID"):
            load()

    def test_non_uuid_drop_value_refused(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "person_id:uuid")
        monkeypatch.setenv("MILLPOND_FILTER_DROP_FIELD_NAME", "person_id")
        monkeypatch.setenv("MILLPOND_FILTER_DROP_VALUES", "nonsense")
        with pytest.raises(RuntimeError, match="MILLPOND_FILTER_DROP_VALUES entry 'nonsense' is not a UUID"):
            load()

    def test_numeric_filter_values_on_a_uuid_pin_are_refused(self, monkeypatch):
        # `_parse_filter_values` types an all-numeric list as ints; those can
        # never be UUID bytes, and this is the shape an operator gets by
        # pinning uuid on a field whose filter was written for team_id.
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "person_id:uuid")
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "person_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "1,2")
        with pytest.raises(RuntimeError, match="is not a UUID"):
            load()

    def test_unpinned_field_is_not_checked(self, monkeypatch):
        # The rule is scoped to the pin: a non-UUID value on a plain string
        # filter field stays perfectly legal.
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "person_id:uuid")
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "1,2")
        assert load().filter_values == (1, 2)

    def test_no_typed_columns_means_no_check(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "person_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "nonsense")
        assert load().filter_values == ("nonsense",)


class TestVariantColumnsConfig:
    """MILLPOND_VARIANT_COLUMNS — dual-write JSON/VARCHAR sources as VARIANT."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    def test_hoglake_variant_knobs_are_inert_on_ducklake(self, monkeypatch):
        # Set for a hoglake pipeline and left in a values file the
        # DuckLake destination also reads: accepted and ignored, never
        # validated, never handed to the DuckLake sink. Both fields stay
        # None, which is how `_NONE_HOGLAKE_FIELDS` says "not this
        # destination's".
        monkeypatch.setenv("MILLPOND_HOGLAKE_VARIANT_ON_INVALID", "raise")
        monkeypatch.setenv("MILLPOND_ALLOW_PYTHON_VARIANT_CODEC", "not-a-bool")
        cfg = load()
        assert cfg.destination == "ducklake"
        assert cfg.hoglake_variant_on_invalid is None
        assert cfg.hoglake_allow_python_variant_codec is None

    def test_unset_yields_none(self):
        cfg = load()
        assert cfg.variant_columns is None

    def test_single_column(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties")
        cfg = load()
        assert cfg.variant_columns == ("properties",)

    def test_multiple_columns_order_preserved(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties,person_properties")
        cfg = load()
        assert cfg.variant_columns == ("properties", "person_properties")

    def test_whitespace_and_dedup(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", " properties , , properties , person_properties ")
        cfg = load()
        assert cfg.variant_columns == ("properties", "person_properties")

    def test_whitespace_only_yields_none(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "   ")
        cfg = load()
        assert cfg.variant_columns is None

    def test_unsafe_name_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "foo; DROP")
        with pytest.raises(RuntimeError, match="unsafe characters"):
            load()

    def test_suffix_name_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties_variant")
        with pytest.raises(RuntimeError, match="already ends with"):
            load()

    def test_suffix_name_rejected_case_insensitive(self, monkeypatch):
        # DuckDB identifiers are case-insensitive, so properties_VARIANT names
        # the same sink column — the misconfiguration guard must still fire.
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties_VARIANT")
        with pytest.raises(RuntimeError, match="already ends with"):
            load()

    def test_log_lists_mappings(self, monkeypatch, caplog):
        import logging

        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties,person_properties")
        with caplog.at_level(logging.INFO, logger="millpond.config"):
            load()
        msgs = [r.message for r in caplog.records]
        assert any(
            "Dual-write VARIANT columns: properties -> properties_variant, "
            "person_properties -> person_properties_variant" in m
            for m in msgs
        )


class TestIncludeValuesConfig:
    """MILLPOND_INCLUDE_VALUES_* — the dynamic include-set source knobs and
    their validation against the static filter config."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")
        monkeypatch.setenv("MILLPOND_FILTER_KEEP_FIELD_NAME", "team_id")
        monkeypatch.setenv("MILLPOND_FILTER_VALUES", "2,50689")

    def test_unset_url_yields_static_only_defaults(self):
        cfg = load()
        assert cfg.include_values_url is None
        assert cfg.include_values_mode == "static"

    def test_mode_without_url_rejected(self, monkeypatch):
        # A set MODE means a dynamic source was intended; a typo'd/missing
        # URL must not silently degrade to static-only.
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_MODE", "authoritative")
        with pytest.raises(RuntimeError, match="MODE is set but"):
            load()

    def test_timeout_knobs(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_REQUEST_TIMEOUT_S", "5")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_STARTUP_TIMEOUT_S", "120")
        cfg = load()
        assert cfg.include_values_request_timeout_s == 5.0
        assert cfg.include_values_startup_timeout_s == 120.0

    def test_non_numeric_knob_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_POLL_INTERVAL_S", "soon")
        with pytest.raises(RuntimeError, match="must be a number"):
            load()

    def test_keep_filter_chain_guarantees_bootstrap(self, monkeypatch):
        # The include-values source's no-bootstrap path must stay
        # unreachable through config: URL requires the keep field, and the
        # keep field requires non-empty static values. If this chain is
        # ever loosened, the empty-seed refusal in include_values.py
        # becomes the only guard — see that module's docstring.
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        cfg = load()
        assert cfg.filter_values, "static filter_values must be non-empty whenever a URL is configured"

    def test_url_with_defaults(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        cfg = load()
        assert cfg.include_values_url == "http://cp/values"
        assert cfg.include_values_mode == "shadow"
        assert cfg.include_values_poll_interval_s == 60.0
        assert cfg.include_values_removal_polls == 5

    def test_authoritative_mode(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_MODE", "authoritative")
        assert load().include_values_mode == "authoritative"

    def test_bad_mode_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_MODE", "yolo")
        with pytest.raises(RuntimeError, match="MODE"):
            load()

    def test_url_requires_keep_filter(self, monkeypatch):
        monkeypatch.delenv("MILLPOND_FILTER_KEEP_FIELD_NAME")
        monkeypatch.delenv("MILLPOND_FILTER_VALUES")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        with pytest.raises(RuntimeError, match="FILTER_KEEP_FIELD_NAME"):
            load()

    def test_auth_header_requires_both_parts(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_AUTH_HEADER_NAME", "X-Secret")
        with pytest.raises(RuntimeError, match="set together"):
            load()

    def test_auth_without_url_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_AUTH_TOKEN", "tok")
        with pytest.raises(RuntimeError, match="requires MILLPOND_INCLUDE_VALUES_URL"):
            load()

    def test_nonpositive_interval_rejected(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_URL", "http://cp/values")
        monkeypatch.setenv("MILLPOND_INCLUDE_VALUES_POLL_INTERVAL_S", "0")
        with pytest.raises(RuntimeError, match="must be positive"):
            load()


class TestDuckdbMemoryLimit:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "4")
        monkeypatch.setenv("POD_NAME", "millpond-events-2")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")

    def test_default_none(self):
        cfg = load()
        assert cfg.duckdb_memory_limit is None

    def test_explicit_value(self, monkeypatch):
        monkeypatch.setenv("DUCKDB_MEMORY_LIMIT", "6GB")
        cfg = load()
        assert cfg.duckdb_memory_limit == "6GB"

    def test_empty_string_treated_as_unset(self, monkeypatch):
        # A chart rendering `value: ""` must not produce SET memory_limit = ''.
        monkeypatch.setenv("DUCKDB_MEMORY_LIMIT", "")
        cfg = load()
        assert cfg.duckdb_memory_limit is None


class TestHoglakeConfig:
    """destination=hoglake config block: required fields, identifier rules,
    partition-expression mapping. The DuckLake block must NOT be required
    when hoglake is selected (and vice versa: stray HOGLAKE_* vars must
    not affect a ducklake deployment)."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "4")
        monkeypatch.setenv("POD_NAME", "millpond-events-2")
        monkeypatch.setenv("MILLPOND_DESTINATION", "hoglake")
        monkeypatch.setenv("HOGLAKE_URL", "http://localhost:28080")
        monkeypatch.setenv("HOGLAKE_CATALOG", "millpond")
        monkeypatch.setenv("HOGLAKE_NAMESPACE", "analytics")
        monkeypatch.setenv("HOGLAKE_TABLE", "events")
        monkeypatch.setenv("HOGLAKE_S3_ACCESS_KEY", "ak")
        monkeypatch.setenv("HOGLAKE_S3_SECRET_KEY", "sk")

    def test_loads_without_any_ducklake_vars(self):
        cfg = load()
        assert cfg.destination == "hoglake"
        assert cfg.hoglake_url == "http://localhost:28080"
        assert cfg.hoglake_catalog == "millpond"
        assert cfg.hoglake_namespace == "analytics"
        assert cfg.hoglake_table == "events"
        assert cfg.hoglake_s3_access_key == "ak"
        assert cfg.hoglake_s3_secret_key == "sk"
        # DuckLake block untouched and unrequired.
        assert cfg.ducklake_table is None
        assert cfg.rds_host is None
        assert cfg.partition_by is None

    def test_table_label_and_group_id_use_hoglake_table(self):
        # The destination is part of the default group id on the hoglake
        # side: a shadow deployment (same topic, same table name, other
        # destination) must not share an offset namespace with the
        # DuckLake pipeline it shadows — they would split the partitions
        # between them and each would write half the rows.
        cfg = load()
        assert cfg.table_label == "events"
        assert cfg.group_id == "millpond-hoglake-test-topic-events"

    def test_optionals_default_to_none(self):
        cfg = load()
        assert cfg.hoglake_data_path is None
        assert cfg.hoglake_s3_endpoint is None
        assert cfg.hoglake_s3_region is None
        assert cfg.hoglake_partition_by is None

    def test_retry_and_timeout_defaults(self):
        # The pair bounds the worst case a single flush can spend inside
        # sink.write(); see the comment in _load_hoglake_fields.
        #
        # SIX, not the eight this used to be. The worst-case model now
        # charges every attempt a _PREPARE_ALLOWANCE_S of local
        # encode-and-upload as well as its request timeout, because a
        # commit the server refuses as `ddl_since_read_snapshot` is
        # REBUILT rather than replayed — and under the old model eight
        # attempts only fit because that work was free.
        cfg = load()
        assert cfg.hoglake_max_retry_count == 6
        # 45, not pyhoglake's 30: the server's commit-lock admission
        # bound is 30s, so an equal client timeout gave up at the same
        # instant the server would have answered 503 + Retry-After, and
        # its explicit backpressure signal surfaced as a
        # transport-uncertain failure instead.
        assert cfg.hoglake_request_timeout_s == 45.0

    @pytest.mark.parametrize("value", ["0", "-1", "sixty-four", "64.0", ""])
    def test_a_bad_upload_concurrency_is_refused_at_load(self, monkeypatch, value):
        # pyhoglake reads PYHOGLAKE_UPLOAD_CONCURRENCY on the upload path
        # and refuses a bad one as a client-side ValidationError, which
        # is_retryable correctly calls permanent — so without this the
        # pod starts clean, takes its partitions and crashes on its first
        # flush over a variable no millpond code mentions. "" is the
        # exception: an empty value is "unset" to pyhoglake too.
        monkeypatch.setenv("PYHOGLAKE_UPLOAD_CONCURRENCY", value)
        if value == "":
            assert load().destination == "hoglake"
            return
        with pytest.raises(RuntimeError, match="PYHOGLAKE_UPLOAD_CONCURRENCY"):
            load()

    def test_a_good_upload_concurrency_loads(self, monkeypatch):
        monkeypatch.setenv("PYHOGLAKE_UPLOAD_CONCURRENCY", " 32 ")
        assert load().destination == "hoglake"

    def test_the_check_matches_pyhoglakes_own_parse(self):
        # One grammar, two readers: a check that refused what pyhoglake
        # accepts (or accepted what it refuses) would be worse than none.
        from pyhoglake.upload import resolve_concurrency

        from millpond.config import _check_upload_concurrency

        for value in ("0", "-1", "sixty-four", "64.0"):
            os.environ["PYHOGLAKE_UPLOAD_CONCURRENCY"] = value
            try:
                with pytest.raises(RuntimeError):
                    _check_upload_concurrency()
                with pytest.raises(Exception):  # noqa: B017,PT011 - pyhoglake's own ValidationError
                    resolve_concurrency(8, None)
            finally:
                del os.environ["PYHOGLAKE_UPLOAD_CONCURRENCY"]

    def test_a_retry_budget_that_outlives_liveness_is_refused(self, monkeypatch):
        # HOGLAKE_MAX_RETRY_COUNT was unbounded while its interaction
        # with the liveness deadline lived in a comment — so the
        # documented trap was one values-file edit away, and springing it
        # looks like a pod SIGKILLed mid-flush with nothing in its logs.
        monkeypatch.setenv("HOGLAKE_MAX_RETRY_COUNT", "40")
        with pytest.raises(RuntimeError, match="liveness deadline"):
            load()

    def test_a_long_timeout_with_few_retries_is_also_refused(self, monkeypatch):
        # It is the PRODUCT that matters, not either knob alone.
        monkeypatch.setenv("HOGLAKE_MAX_RETRY_COUNT", "4")
        monkeypatch.setenv("HOGLAKE_REQUEST_TIMEOUT_S", "200")
        with pytest.raises(RuntimeError, match="liveness deadline"):
            load()

    def test_the_defaults_fit_inside_the_liveness_budget(self):
        from millpond.config import _LIVENESS_BUDGET_S, _hoglake_worst_case_flush_s

        cfg = load()
        worst = _hoglake_worst_case_flush_s(cfg.hoglake_max_retry_count, cfg.hoglake_request_timeout_s)
        assert worst <= _LIVENESS_BUDGET_S
        # With MARGIN, not by a hair. The old defaults cleared the
        # deadline by ~6s of 480, which is inside the error bar of every
        # term in the model — and the failure it guards is a SIGKILL
        # mid-flush with nothing in the pod's logs.
        assert _LIVENESS_BUDGET_S - worst >= 30.0

    def test_the_model_charges_every_attempt_for_its_own_prepare(self):
        # The hoglake retry REBUILDS: a `ddl_since_read_snapshot` refusal
        # discards the uploaded payload, so the next attempt re-encodes
        # and re-uploads the whole fanout. A model that only counted
        # request timeouts priced that at zero and let the default budget
        # sit ~6s inside the liveness deadline.
        from millpond.config import _PREPARE_ALLOWANCE_S, _hoglake_worst_case_flush_s

        one = _hoglake_worst_case_flush_s(1, 10.0)
        two = _hoglake_worst_case_flush_s(2, 10.0)
        assert two - one >= 10.0 + _PREPARE_ALLOWANCE_S

    @pytest.mark.parametrize(
        "value",
        [
            "/bucket/millpond/",
            "bucket/millpond/",
            "https://bucket.s3.amazonaws.com/millpond/",
            "s3:/bucket/millpond/",
            "s3://",
        ],
    )
    def test_a_data_path_that_is_not_an_s3_uri_is_refused(self, value, monkeypatch):
        # Frozen into the catalog row at creation, and hoglake has no
        # route to delete a catalog: a typo mints a permanently unusable
        # catalog under a name nobody can reuse.
        monkeypatch.setenv("HOGLAKE_DATA_PATH", value)
        with pytest.raises(RuntimeError, match="HOGLAKE_DATA_PATH"):
            load()

    @pytest.mark.parametrize(
        "value",
        ["s3://bucket", "s3://bucket/", "s3://bucket/millpond/", "s3://my-lake.prod/a/b/c"],
    )
    def test_valid_s3_data_paths_are_accepted(self, value, monkeypatch):
        monkeypatch.setenv("HOGLAKE_DATA_PATH", value)
        assert load().hoglake_data_path == value

    def test_retry_and_timeout_overrides(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_MAX_RETRY_COUNT", "3")
        monkeypatch.setenv("HOGLAKE_REQUEST_TIMEOUT_S", "5.5")
        cfg = load()
        assert cfg.hoglake_max_retry_count == 3
        assert cfg.hoglake_request_timeout_s == 5.5

    @pytest.mark.parametrize(
        ("var", "value"),
        [
            ("HOGLAKE_MAX_RETRY_COUNT", "0"),
            ("HOGLAKE_MAX_RETRY_COUNT", "-1"),
            ("HOGLAKE_MAX_RETRY_COUNT", "lots"),
            ("HOGLAKE_REQUEST_TIMEOUT_S", "0"),
            ("HOGLAKE_REQUEST_TIMEOUT_S", "soon"),
        ],
    )
    def test_nonsense_retry_knobs_refused(self, var, value, monkeypatch):
        monkeypatch.setenv(var, value)
        with pytest.raises(RuntimeError, match=var):
            load()

    def test_compression_defaults_to_zstd_3(self):
        # NOT pyhoglake's default, which is pyarrow's SNAPPY (~4x larger
        # on events). See _hoglake_compression.
        cfg = load()
        assert (cfg.hoglake_compression, cfg.hoglake_compression_level) == ("zstd", 3)

    @pytest.mark.parametrize(
        ("codec", "level", "expected"),
        [
            ("ZSTD", "", ("zstd", 3)),
            (" zstd ", "", ("zstd", 3)),
            ("zstd", "9", ("zstd", 9)),
            ("zstd", " 1 ", ("zstd", 1)),
            ("snappy", "", ("snappy", None)),
            ("none", "", ("none", None)),
        ],
    )
    def test_compression_passes_through(self, monkeypatch, codec, level, expected):
        monkeypatch.setenv("HOGLAKE_COMPRESSION", codec)
        monkeypatch.setenv("HOGLAKE_COMPRESSION_LEVEL", level)
        cfg = load()
        assert (cfg.hoglake_compression, cfg.hoglake_compression_level) == expected

    @pytest.mark.parametrize(
        ("codec", "level", "match"),
        [
            # Compaction cannot decode brotli; gzip is too slow for the
            # flush path. pyhoglake decides; millpond names the variables.
            ("brotli", "", "not allowed"),
            ("gzip", "6", "not allowed"),
            ("lzo", "", "not allowed"),
            ("zstd", "three", "must be an integer"),
            ("zstd", "3.0", "must be an integer"),
            ("snappy", "3", "takes no compression_level"),
            ("none", "1", "takes no compression_level"),
            ("zstd", "0", r"outside \[1, 9\]"),
            ("zstd", "-1", r"outside \[1, 9\]"),
            ("zstd", "10", r"outside \[1, 9\]"),
        ],
    )
    def test_a_bad_compression_is_refused_at_load(self, monkeypatch, codec, level, match):
        # pyhoglake refuses these as a permanent client-side error on the
        # first flush; refusing at load names the variable instead.
        monkeypatch.setenv("HOGLAKE_COMPRESSION", codec)
        monkeypatch.setenv("HOGLAKE_COMPRESSION_LEVEL", level)
        with pytest.raises(RuntimeError, match=match) as excinfo:
            load()
        assert "HOGLAKE_COMPRESSION" in str(excinfo.value)

    def test_the_installed_pyhoglake_takes_a_codec(self):
        # The pin guard. millpond passes compression= and
        # compression_level= on every flush; a pyhoglake without them
        # raises TypeError there, which is_retryable calls permanent, so
        # every hoglake pod would crash on its first flush. The unit suite
        # otherwise only ever sees a MagicMock table.
        import inspect

        from pyhoglake import Table

        params = inspect.signature(Table.prepare_append_tables).parameters
        assert {"compression", "compression_level"} <= params.keys()

    def test_variant_on_invalid_defaults_to_null(self):
        # millrace's posture: one unencodable row is one SQL NULL in that
        # column, never a wedged partition. See _hoglake_variant_on_invalid.
        assert load().hoglake_variant_on_invalid == "null"

    @pytest.mark.parametrize("raw, expected", [("raise", "raise"), ("RAISE", "raise"), (" null ", "null")])
    def test_variant_on_invalid_parses(self, monkeypatch, raw, expected):
        monkeypatch.setenv("MILLPOND_HOGLAKE_VARIANT_ON_INVALID", raw)
        assert load().hoglake_variant_on_invalid == expected

    @pytest.mark.parametrize("raw", ["skip", "true", "0", "NULL "])
    def test_variant_on_invalid_refuses_anything_else(self, monkeypatch, raw):
        monkeypatch.setenv("MILLPOND_HOGLAKE_VARIANT_ON_INVALID", raw if raw != "NULL " else "nul")
        with pytest.raises(RuntimeError, match="MILLPOND_HOGLAKE_VARIANT_ON_INVALID"):
            load()

    def test_variant_columns_refusal_points_at_the_live_variant_columns(self, monkeypatch):
        # Still refused on hoglake, for a different reason than before:
        # the knob is the DuckLake companion dual-write, and a hoglake
        # destination's variant columns are the table's declaration,
        # written from the same-named source field with no config.
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties")
        with pytest.raises(RuntimeError) as info:
            load()
        message = str(info.value)
        assert "MILLPOND_VARIANT_COLUMNS" in message
        assert "DuckLake dual-write" in message
        assert "same-named source field" in message

    def test_the_variant_codec_resolves_to_native_here(self):
        # The `variant-codec` extra is a dependency, so the venv this
        # suite runs in has the wheel, and `auto` resolves to the Rust
        # codec. If this fails the extra did not install on this
        # platform — the same thing the Dockerfile asserts for the image.
        from millpond.config import variant_codec_backend

        assert variant_codec_backend() == "native"
        assert load().hoglake_allow_python_variant_codec is False

    def test_the_backend_is_pyhoglakes_import_time_mode_not_the_environment(self, monkeypatch):
        # pyhoglake reads PYHOGLAKE_VARIANT_CODEC once, into MODE; a
        # process whose environment changed since encodes with MODE, so
        # the label has to come from MODE too (millrace's `variant_codec`
        # reads the same constant).
        from millpond.config import variant_codec_backend

        monkeypatch.setenv("PYHOGLAKE_VARIANT_CODEC", "python")
        assert variant_codec_backend() == "native"
        with patch("pyhoglake._variant_backend.MODE", "python"):
            assert variant_codec_backend() == "python"
        with patch("pyhoglake._variant_backend.native", return_value=(None, "no wheel")):
            assert variant_codec_backend() == "python"
        with patch("pyhoglake._variant_backend.native", side_effect=AttributeError("moved")):
            assert variant_codec_backend() == "unknown"

    def test_a_python_variant_codec_is_not_refused_at_load(self):
        # The refusal is the sink's, at resolve of a table WITH a variant
        # column (HoglakeSink._check_variant_columns): a string-only pod
        # is not coupled to a codec it never uses. load() only parses the
        # override and logs the codec.
        with patch("pyhoglake._variant_backend.MODE", "python"):
            cfg = load()
        assert cfg.hoglake_allow_python_variant_codec is False

    def test_the_python_variant_codec_can_be_allowed_explicitly(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_ALLOW_PYTHON_VARIANT_CODEC", "true")
        with patch("pyhoglake._variant_backend.MODE", "python"):
            assert load().hoglake_allow_python_variant_codec is True

    @pytest.mark.parametrize("raw", ["1", "yes", "on", "allow", "ture"])
    def test_a_bad_allow_python_codec_is_refused_at_load(self, monkeypatch, raw):
        monkeypatch.setenv("MILLPOND_ALLOW_PYTHON_VARIANT_CODEC", raw)
        with pytest.raises(RuntimeError, match="MILLPOND_ALLOW_PYTHON_VARIANT_CODEC"):
            load()

    def test_the_flush_deadline_reserves_the_measured_prepare_when_it_is_larger(self):
        # The runtime reservation is max(floor, measured x safety): a
        # pod whose prepares take 40 s reserves 60 s per attempt, one
        # whose prepares take 2 s keeps the floor.
        from millpond.config import _PREPARE_ALLOWANCE_S, _PREPARE_SAFETY, hoglake_flush_deadline

        budget, floor_cost = hoglake_flush_deadline(45.0)
        assert floor_cost == 45.0 + _PREPARE_ALLOWANCE_S
        assert hoglake_flush_deadline(45.0, None) == (budget, floor_cost)
        assert hoglake_flush_deadline(45.0, 2.0) == (budget, floor_cost)
        assert hoglake_flush_deadline(45.0, 40.0) == (budget, 45.0 + 40.0 * _PREPARE_SAFETY)
        assert _PREPARE_SAFETY > 1.0

    def test_deferred_stats_defaults_on(self):
        # NOT pyhoglake's default (False: ship inline). `false` is the
        # rollback. See _hoglake_deferred_stats.
        assert load().hoglake_deferred_stats is True

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [("true", True), ("TRUE", True), (" True ", True), ("false", False), ("FALSE", False), ("", True)],
    )
    def test_deferred_stats_parses(self, monkeypatch, raw, expected):
        monkeypatch.setenv("HOGLAKE_DEFERRED_STATS", raw)
        assert load().hoglake_deferred_stats is expected

    @pytest.mark.parametrize("raw", ["1", "0", "yes", "no", "on", "off", "ture", "deferred", "t"])
    def test_a_bad_deferred_stats_is_refused_at_load(self, monkeypatch, raw):
        monkeypatch.setenv("HOGLAKE_DEFERRED_STATS", raw)
        with pytest.raises(RuntimeError, match="HOGLAKE_DEFERRED_STATS"):
            load()

    def test_the_installed_pyhoglake_takes_deferred_stats(self):
        # The pin guard: the sink passes deferred_stats= on every flush,
        # and a pyhoglake without it raises a permanent TypeError there.
        import inspect

        from pyhoglake import IdlessFilesPresentError, Table

        assert "deferred_stats" in inspect.signature(Table.prepare_append_tables).parameters
        # The alter path catches this by type; without it the refusal
        # falls into the generic arm, which drops the column.
        from pyhoglake import CommitConflictError

        assert IdlessFilesPresentError.retryable is False
        assert not issubclass(IdlessFilesPresentError, CommitConflictError)

    def test_a_pyhoglake_without_deferred_stats_is_refused_at_load(self, monkeypatch):
        import pyhoglake

        def old(self, groups, *, idempotency_key, compression=None, compression_level=None):
            raise AssertionError("not called")

        monkeypatch.setattr(pyhoglake.Table, "prepare_append_tables", old)
        with pytest.raises(
            RuntimeError,
            match=r"HOGLAKE_DEFERRED_STATS needs a pyhoglake whose `prepare_append_tables` takes `deferred_stats=`",
        ):
            load()

    def test_retry_knobs_nulled_for_ducklake(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_DESTINATION", "ducklake")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")
        monkeypatch.setenv("HOGLAKE_MAX_RETRY_COUNT", "99")
        cfg = load()
        assert cfg.hoglake_max_retry_count is None
        assert cfg.hoglake_request_timeout_s is None
        assert cfg.hoglake_compression is None
        assert cfg.hoglake_compression_level is None
        assert cfg.hoglake_deferred_stats is None
        assert cfg.hoglake_variant_on_invalid is None

    def test_optionals_pass_through(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_DATA_PATH", "s3://bucket/millpond/")
        monkeypatch.setenv("HOGLAKE_S3_ENDPOINT", "http://localhost:29000")
        monkeypatch.setenv("HOGLAKE_S3_REGION", "us-east-1")
        cfg = load()
        assert cfg.hoglake_data_path == "s3://bucket/millpond/"
        assert cfg.hoglake_s3_endpoint == "http://localhost:29000"
        assert cfg.hoglake_s3_region == "us-east-1"

    @pytest.mark.parametrize(
        "missing",
        [
            "HOGLAKE_URL",
            "HOGLAKE_CATALOG",
            "HOGLAKE_NAMESPACE",
            "HOGLAKE_TABLE",
        ],
    )
    def test_missing_required_var_raises_naming_it(self, missing, monkeypatch):
        monkeypatch.delenv(missing)
        with pytest.raises(RuntimeError, match=missing):
            load()

    def test_both_s3_keys_set_is_static_credentials(self):
        # The MinIO/local-dev/CI shape: explicit keys reach pyarrow.
        cfg = load()
        assert cfg.hoglake_s3_access_key == "ak"
        assert cfg.hoglake_s3_secret_key == "sk"

    def test_neither_s3_key_set_is_the_default_credential_chain(self, monkeypatch):
        # The Kubernetes shape: no keys at all, so pyhoglake passes none
        # to pyarrow and the AWS SDK resolves the ServiceAccount's
        # web-identity token (IRSA). Unset must not be a startup refusal.
        monkeypatch.delenv("HOGLAKE_S3_ACCESS_KEY")
        monkeypatch.delenv("HOGLAKE_S3_SECRET_KEY")
        cfg = load()
        assert cfg.hoglake_s3_access_key is None
        assert cfg.hoglake_s3_secret_key is None

    @pytest.mark.parametrize("present", ["HOGLAKE_S3_ACCESS_KEY", "HOGLAKE_S3_SECRET_KEY"])
    def test_one_s3_key_without_the_other_is_refused_naming_both(self, present, monkeypatch):
        # Half a static credential pair is never what anyone means.
        # pyarrow does refuse it on its own — `S3FileSystem(access_key=...)`
        # with no secret raises ValueError — but it does so at the first
        # filesystem build, from inside pyhoglake, in a message that
        # names neither environment variable. Refusing at config load
        # costs no network, fires before anything else is built, and
        # names BOTH vars so the operator can see which half is missing.
        for var in ("HOGLAKE_S3_ACCESS_KEY", "HOGLAKE_S3_SECRET_KEY"):
            if var != present:
                monkeypatch.delenv(var)
        with pytest.raises(RuntimeError) as excinfo:
            load()
        message = str(excinfo.value)
        assert "HOGLAKE_S3_ACCESS_KEY" in message
        assert "HOGLAKE_S3_SECRET_KEY" in message

    @pytest.mark.parametrize("blank", ["", "   "])
    def test_empty_string_keys_count_as_unset(self, blank, monkeypatch):
        # A chart rendering `value: ""` for an absent Secret must mean
        # "use the credential chain", not "authenticate as the empty
        # string" — and must not trip the pair rule either.
        monkeypatch.setenv("HOGLAKE_S3_ACCESS_KEY", blank)
        monkeypatch.setenv("HOGLAKE_S3_SECRET_KEY", blank)
        cfg = load()
        assert cfg.hoglake_s3_access_key is None
        assert cfg.hoglake_s3_secret_key is None

    def test_one_blank_key_is_still_refused(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_S3_ACCESS_KEY", "")
        with pytest.raises(RuntimeError) as excinfo:
            load()
        assert "HOGLAKE_S3_ACCESS_KEY" in str(excinfo.value)
        assert "HOGLAKE_S3_SECRET_KEY" in str(excinfo.value)

    def test_region_still_loads_without_static_keys(self, monkeypatch):
        # HOGLAKE_S3_REGION is independent of the credential source: the
        # AWS SDK needs the region whether the keys are static or come
        # from the chain.
        monkeypatch.delenv("HOGLAKE_S3_ACCESS_KEY")
        monkeypatch.delenv("HOGLAKE_S3_SECRET_KEY")
        monkeypatch.setenv("HOGLAKE_S3_REGION", "us-east-1")
        monkeypatch.setenv("HOGLAKE_S3_ENDPOINT", "http://localhost:29000")
        cfg = load()
        assert cfg.hoglake_s3_region == "us-east-1"
        assert cfg.hoglake_s3_endpoint == "http://localhost:29000"

    @pytest.mark.parametrize(
        "name",
        [
            "Millpond",  # catalog names must start lower-case
            "9lake",
            "bad.dot",
            "x" * 64,  # catalog max 63
        ],
    )
    def test_bad_catalog_name_rejected(self, name, monkeypatch):
        monkeypatch.setenv("HOGLAKE_CATALOG", name)
        with pytest.raises(RuntimeError, match="HOGLAKE_CATALOG"):
            load()

    @pytest.mark.parametrize("var", ["HOGLAKE_NAMESPACE", "HOGLAKE_TABLE"])
    @pytest.mark.parametrize("name", ["9abc", "a.b", "a b", "x" * 129])
    def test_bad_namespace_or_table_rejected(self, var, name, monkeypatch):
        monkeypatch.setenv(var, name)
        with pytest.raises(RuntimeError, match=var):
            load()

    def test_variant_columns_refused_for_hoglake(self, monkeypatch):
        # Hoglake has no VARIANT column type; a configured dual-write must
        # refuse at startup rather than silently no-op (mixed fleets rot
        # on silent config no-ops).
        monkeypatch.setenv("MILLPOND_VARIANT_COLUMNS", "properties")
        with pytest.raises(RuntimeError, match="MILLPOND_VARIANT_COLUMNS"):
            load()

    def test_ducklake_partitioning_without_a_hoglake_spec_refused(self, monkeypatch):
        # Flipping MILLPOND_DESTINATION on an existing values file leaves
        # DUCKLAKE_PARTITION_BY behind, and the hoglake block nulls it —
        # so the pipeline that was partitioned yesterday creates an
        # UNPARTITIONED hoglake table today and nothing says a word.
        # Same treatment as MILLPOND_VARIANT_COLUMNS: refuse, and make
        # the operator state the intent.
        monkeypatch.setenv("DUCKLAKE_PARTITION_BY", "year(timestamp),month(timestamp)")
        with pytest.raises(RuntimeError, match="HOGLAKE_PARTITION_BY"):
            load()

    def test_ducklake_partitioning_ignored_once_a_hoglake_spec_is_given(self, monkeypatch):
        monkeypatch.setenv("DUCKLAKE_PARTITION_BY", "year(timestamp)")
        monkeypatch.setenv("HOGLAKE_PARTITION_BY", "month(_inserted_at)")
        cfg = load()
        assert cfg.hoglake_partition_by == (("_inserted_at", "month", None),)
        assert cfg.partition_by is None

    def test_typed_columns_allowed_for_hoglake(self, monkeypatch):
        # Typed pins act upstream in arrow_converter — destination-neutral.
        monkeypatch.setenv("MILLPOND_TYPED_COLUMNS", "timestamp:timestamptz")
        cfg = load()
        assert cfg.typed_columns == (("timestamp", "timestamptz"),)

    def test_hyphenated_table_accepted(self, monkeypatch):
        # hoglake identifiers allow hyphens (unlike DuckLake's table regex).
        monkeypatch.setenv("HOGLAKE_TABLE", "events-v2")
        cfg = load()
        assert cfg.hoglake_table == "events-v2"

    def test_stray_hoglake_vars_ignored_for_ducklake(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_DESTINATION", "ducklake")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")
        # Even a malformed hoglake partition expression must not matter.
        monkeypatch.setenv("HOGLAKE_PARTITION_BY", "truncate(")
        # Nor a malformed deferred-stats flag, nor a pyhoglake whose
        # prepare_append_tables predates it: a DuckLake pod never asks.
        monkeypatch.setenv("HOGLAKE_DEFERRED_STATS", "bogus")
        import pyhoglake

        def old_prepare(self, tables, **kwargs):
            raise AssertionError("not called")

        monkeypatch.setattr(pyhoglake.Table, "prepare_append_tables", old_prepare)
        cfg = load()
        assert cfg.destination == "ducklake"
        assert cfg.hoglake_url is None
        assert cfg.hoglake_partition_by is None
        assert cfg.hoglake_deferred_stats is None
        assert cfg.hoglake_variant_on_invalid is None


class TestHoglakePartitionBy:
    """HOGLAKE_PARTITION_BY maps millpond's partition-expression grammar to
    hoglake's transform vocabulary (identity, year, month, day, hour,
    bucket) AT STARTUP. Unmappable expressions are refused with a clear
    error — never deferred to a per-batch failure."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "4")
        monkeypatch.setenv("POD_NAME", "millpond-events-2")
        monkeypatch.setenv("MILLPOND_DESTINATION", "hoglake")
        monkeypatch.setenv("HOGLAKE_URL", "http://localhost:28080")
        monkeypatch.setenv("HOGLAKE_CATALOG", "millpond")
        monkeypatch.setenv("HOGLAKE_NAMESPACE", "analytics")
        monkeypatch.setenv("HOGLAKE_TABLE", "events")
        monkeypatch.setenv("HOGLAKE_S3_ACCESS_KEY", "ak")
        monkeypatch.setenv("HOGLAKE_S3_SECRET_KEY", "sk")

    def test_bare_column_is_identity(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_PARTITION_BY", "team_id")
        cfg = load()
        assert cfg.hoglake_partition_by == (("team_id", "identity", None),)

    def test_temporal_transforms(self, monkeypatch):
        monkeypatch.setenv(
            "HOGLAKE_PARTITION_BY",
            "year(_inserted_at), month(_inserted_at), day(_inserted_at), hour(_inserted_at)",
        )
        cfg = load()
        assert cfg.hoglake_partition_by == (
            ("_inserted_at", "year", None),
            ("_inserted_at", "month", None),
            ("_inserted_at", "day", None),
            ("_inserted_at", "hour", None),
        )

    def test_bucket_with_param(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_PARTITION_BY", "bucket(team_id, 16)")
        cfg = load()
        assert cfg.hoglake_partition_by == (("team_id", "bucket", 16),)

    def test_mixed_expression(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_PARTITION_BY", "team_id,month(_inserted_at)")
        cfg = load()
        assert cfg.hoglake_partition_by == (
            ("team_id", "identity", None),
            ("_inserted_at", "month", None),
        )

    @pytest.mark.parametrize(
        "expr",
        [
            "truncate(ts)",  # client-side-only transform; server refuses it
            "void(ts)",
            "date_trunc(day, ts)",
        ],
    )
    def test_unknown_transform_refused_listing_vocabulary(self, expr, monkeypatch):
        monkeypatch.setenv("HOGLAKE_PARTITION_BY", expr)
        with pytest.raises(RuntimeError, match="identity, year, month, day, hour, bucket"):
            load()

    @pytest.mark.parametrize(
        "expr",
        [
            "year(",  # unbalanced
            "year()",  # no column
            "year(a,b)",  # arity
            "bucket(team_id)",  # bucket needs a param
            "bucket(team_id, 0)",  # param must be positive
            "bucket(team_id, x)",  # param must be an int
            "hour(bad.col)",  # unsafe column name
            ",",  # empty entries only
        ],
    )
    def test_malformed_expression_refused(self, expr, monkeypatch):
        monkeypatch.setenv("HOGLAKE_PARTITION_BY", expr)
        with pytest.raises(RuntimeError, match="HOGLAKE_PARTITION_BY"):
            load()


class TestRecoveryConfig:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "1")
        monkeypatch.setenv("POD_NAME", "millpond-events-0")
        monkeypatch.setenv("MILLPOND_DESTINATION", "hoglake")
        monkeypatch.setenv("HOGLAKE_URL", "http://localhost:28080")
        monkeypatch.setenv("HOGLAKE_CATALOG", "millpond")
        monkeypatch.setenv("HOGLAKE_NAMESPACE", "analytics")
        monkeypatch.setenv("HOGLAKE_TABLE", "events")

    def test_recovery_accepts_single_replica(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", "/var/lib/millpond/recovery.db")
        cfg = load()
        assert cfg.recovery_state_path == "/var/lib/millpond/recovery.db"

    def test_recovery_rejects_multiple_replicas(self, monkeypatch):
        monkeypatch.setenv("REPLICA_COUNT", "2")
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", "/var/lib/millpond/recovery.db")
        with pytest.raises(RuntimeError, match="REPLICA_COUNT=1"):
            load()

    def test_recovery_rejects_in_memory_ledger(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_RECOVERY_STATE_PATH", ":memory:")
        with pytest.raises(RuntimeError, match="cannot be ':memory:'"):
            load()


class TestHoglakeAuthConfig:
    """HOGLAKE_AUTH_*: how millpond authenticates to the catalog. One
    source or none; the credential trio is all-or-nothing; a file must be
    readable and non-empty at startup."""

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "test-topic")
        monkeypatch.setenv("REPLICA_COUNT", "4")
        monkeypatch.setenv("POD_NAME", "millpond-events-2")
        monkeypatch.setenv("MILLPOND_DESTINATION", "hoglake")
        monkeypatch.setenv("HOGLAKE_URL", "http://localhost:28080")
        monkeypatch.setenv("HOGLAKE_CATALOG", "millpond")
        monkeypatch.setenv("HOGLAKE_NAMESPACE", "analytics")
        monkeypatch.setenv("HOGLAKE_TABLE", "events")
        for var in (
            "HOGLAKE_AUTH_TOKEN_URL",
            "HOGLAKE_AUTH_CLIENT_ID",
            "HOGLAKE_AUTH_CLIENT_SECRET",
            "HOGLAKE_AUTH_AUDIENCE",
            "HOGLAKE_AUTH_TOKEN",
            "HOGLAKE_AUTH_TOKEN_FILE",
        ):
            monkeypatch.delenv(var, raising=False)

    def test_nothing_configured_is_no_credential(self):
        cfg = load()
        assert cfg.hoglake_auth_source == "none"
        assert cfg.hoglake_auth_token_url is None
        assert cfg.hoglake_auth_token is None
        assert cfg.hoglake_auth_token_file is None

    def test_client_credentials_trio(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN_URL", "http://issuer.local/oauth/token")
        monkeypatch.setenv("HOGLAKE_AUTH_CLIENT_ID", "hlc_abc")
        monkeypatch.setenv("HOGLAKE_AUTH_CLIENT_SECRET", "s3cret")
        cfg = load()
        assert cfg.hoglake_auth_source == "client_credentials"
        assert cfg.hoglake_auth_token_url == "http://issuer.local/oauth/token"
        assert cfg.hoglake_auth_client_id == "hlc_abc"
        assert cfg.hoglake_auth_client_secret == "s3cret"
        # Unset audience is left to the client's default (`hoglake`).
        assert cfg.hoglake_auth_audience is None

    def test_audience_rides_with_the_credentials(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN_URL", "http://issuer.local/oauth/token")
        monkeypatch.setenv("HOGLAKE_AUTH_CLIENT_ID", "hlc_abc")
        monkeypatch.setenv("HOGLAKE_AUTH_CLIENT_SECRET", "s3cret")
        monkeypatch.setenv("HOGLAKE_AUTH_AUDIENCE", "hoglake-eu")
        assert load().hoglake_auth_audience == "hoglake-eu"

    def test_audience_without_credentials_is_refused(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_AUTH_AUDIENCE", "hoglake")
        with pytest.raises(RuntimeError, match="HOGLAKE_AUTH_AUDIENCE"):
            load()

    @pytest.mark.parametrize(
        "missing",
        ["HOGLAKE_AUTH_TOKEN_URL", "HOGLAKE_AUTH_CLIENT_ID", "HOGLAKE_AUTH_CLIENT_SECRET"],
    )
    def test_a_partial_credential_trio_is_refused_naming_the_missing_one(self, missing, monkeypatch):
        for var in ("HOGLAKE_AUTH_TOKEN_URL", "HOGLAKE_AUTH_CLIENT_ID", "HOGLAKE_AUTH_CLIENT_SECRET"):
            if var != missing:
                monkeypatch.setenv(var, "x")
        with pytest.raises(RuntimeError) as excinfo:
            load()
        message = str(excinfo.value)
        assert missing in message
        assert "must be set together" in message

    def test_fixed_token(self, monkeypatch):
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN", "eyJ.fixed.token")
        cfg = load()
        assert cfg.hoglake_auth_source == "token"
        assert cfg.hoglake_auth_token == "eyJ.fixed.token"

    def test_token_file_must_be_readable_and_non_empty(self, monkeypatch, tmp_path):
        path = tmp_path / "token"
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN_FILE", str(path))
        with pytest.raises(RuntimeError, match="cannot be read"):
            load()
        path.write_text("  \n")
        with pytest.raises(RuntimeError, match="is empty"):
            load()
        path.write_text("eyJ.file.token\n")
        cfg = load()
        assert cfg.hoglake_auth_source == "token_file"
        assert cfg.hoglake_auth_token_file == str(path)
        # The file's CONTENT is not copied into the config: the sink reads
        # the file so a rotation is picked up without a restart.
        assert cfg.hoglake_auth_token is None

    @pytest.mark.parametrize(
        "extra",
        [
            {"HOGLAKE_AUTH_TOKEN": "t"},
            {"HOGLAKE_AUTH_TOKEN_FILE": "/dev/null"},
        ],
    )
    def test_two_sources_are_refused(self, extra, monkeypatch):
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN_URL", "http://issuer.local/oauth/token")
        monkeypatch.setenv("HOGLAKE_AUTH_CLIENT_ID", "hlc_abc")
        monkeypatch.setenv("HOGLAKE_AUTH_CLIENT_SECRET", "s3cret")
        for key, value in extra.items():
            monkeypatch.setenv(key, value)
        with pytest.raises(RuntimeError, match="only one way of authenticating"):
            load()

    def test_token_and_token_file_together_are_refused(self, monkeypatch, tmp_path):
        path = tmp_path / "token"
        path.write_text("x")
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN", "t")
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN_FILE", str(path))
        with pytest.raises(RuntimeError, match="only one way of authenticating"):
            load()

    def test_blank_values_count_as_unset(self, monkeypatch):
        # A chart rendering `value: ""` for an absent Secret.
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN", "   ")
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN_URL", "")
        assert load().hoglake_auth_source == "none"

    def test_ducklake_destination_ignores_the_auth_vars(self, monkeypatch):
        monkeypatch.setenv("MILLPOND_DESTINATION", "ducklake")
        monkeypatch.setenv("DUCKLAKE_TABLE", "events")
        monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://bucket/data")
        monkeypatch.setenv("DUCKLAKE_RDS_HOST", "host")
        monkeypatch.setenv("DUCKLAKE_RDS_PASSWORD", "pass")
        monkeypatch.setenv("DUCKLAKE_CONNECTION", ":memory:")
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN", "t")
        monkeypatch.setenv("HOGLAKE_AUTH_TOKEN_URL", "http://x")  # half a trio, which hoglake would refuse
        cfg = load()
        assert cfg.destination == "ducklake"
        assert cfg.hoglake_auth_token is None
        assert cfg.hoglake_auth_source == "none"
