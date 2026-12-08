"""Submit the streaming event-time energy job."""

import argparse
import json
import logging
import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from pyflink.common import Duration, Row, Types, WatermarkStrategy  # type: ignore[import-untyped]
from pyflink.common.watermark_strategy import TimestampAssigner  # type: ignore[import-untyped]
from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment  # type: ignore[import-untyped]
from pyflink.datastream.functions import FlatMapFunction, KeyedProcessFunction  # type: ignore[import-untyped]
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor  # type: ignore[import-untyped]
from pyflink.java_gateway import get_gateway  # type: ignore[import-untyped]
from pyflink.table import Schema, StreamTableEnvironment, TableDescriptor  # type: ignore[import-untyped]

from soly_processing.energy import (
    InstallationProfile,
    Measurement,
    from_transport_event,
)
from soly_processing.energy_windows import (
    MINUTE_US,
    Cursor,
    Evaluation,
    Pending,
    epoch_us,
    evaluate_window,
    minute_start,
    remember,
    result_rows,
)
from soly_processing.transport import RejectedRecord, validate_record
from soly_processing.transport_job import create_source

LOG = logging.getLogger(__name__)
PK = ("evaluation_id", "installation_id", "window_start_us", "metric")
JDBC_TYPES = (
    "STRING",
    "BYTES",
    "BIGINT",
    "STRING",
    "INT",
    "BIGINT",
    "BIGINT",
    "BIGINT",
    "BIGINT",
    "BIGINT",
    "BOOLEAN",
    "DECIMAL(38,12)",
    "DECIMAL(38,12)",
    "BIGINT",
    "BIGINT",
    "BIGINT",
    "BIGINT",
    "STRING",
)
COLUMNS = PK + (
    "result_version",
    "evaluation_start_us",
    "evaluation_end_us",
    "window_end_us",
    "evaluated_start_us",
    "evaluated_end_us",
    "partial_window",
    "covered_energy_wh",
    "energy_wh",
    "valid_us",
    "missing_us",
    "invalid_us",
    "conflict_us",
    "quality_reasons",
)


@dataclass(frozen=True, slots=True)
class Event:
    installation: str
    effective_us: int
    topic: str
    partition: int
    offset: int
    measurement: Measurement | None


def read_profiles(paths: list[Path]) -> dict[str, InstallationProfile]:
    profiles = {}
    for path in paths:
        try:
            body = json.loads(
                path.read_text(encoding="utf-8"), object_pairs_hook=unique
            )
            if not isinstance(body, dict) or set(body) != {
                "installation_id",
                "entities",
            }:
                raise ValueError("Expected a v1 installation profile.")
            if not isinstance(body["entities"], dict):
                raise ValueError("Expected an object for entities.")
            profile = InstallationProfile(body["installation_id"], body["entities"])
            if profile.installation_id in profiles:
                raise ValueError("Installation profile is declared more than once.")
            profiles[profile.installation_id] = profile
        except (ValueError, TypeError) as error:
            raise ValueError(f"{path}: invalid v1 installation profile.") from error
    return profiles


def unique(items: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("Duplicate JSON member.")
    return result


class ValidateEnergyEvent(FlatMapFunction):  # type: ignore[misc]
    def __init__(
        self, profiles: dict[str, InstallationProfile], evaluation: Evaluation
    ) -> None:
        self.entities = {
            key: set(dict(profile.entities)) for key, profile in profiles.items()
        }
        self.evaluation = evaluation

    def open(self, runtime_context: Any) -> None:
        metrics = runtime_context.get_metrics_group()
        self.rejected = metrics.counter("rejected_records")
        self.unmapped = metrics.counter("unmapped_records")

    def flat_map(self, row: Row) -> Iterator[Event]:
        key, payload, topic, partition, offset = row
        try:
            event = validate_record(
                None if key is None else bytes(key),
                None if payload is None else bytes(payload),
            )
        except RejectedRecord as error:
            self.rejected.inc()
            LOG.warning(
                "SOLY_ENERGY_REJECT code=%s topic=%s partition=%d offset=%d field=%s",
                error.code,
                topic,
                partition,
                offset,
                error.pointer,
            )
            return

        installation = event.installation_id.decode("utf-8")
        measurement = from_transport_event(event)
        entities = self.entities.get(installation)
        if entities is None or (
            measurement is not None and measurement.entity_id not in entities
        ):
            self.unmapped.inc()
            code, field = (
                ("UNKNOWN_INSTALLATION", "/installation_id")
                if entities is None
                else ("UNKNOWN_ENTITY", "/entity_id")
            )
            LOG.warning(
                "SOLY_ENERGY_REJECT code=%s topic=%s partition=%d offset=%d field=%s",
                code,
                topic,
                partition,
                offset,
                field,
            )
            return

        effective_us = epoch_us(
            measurement.effective_at
            if measurement is not None
            else datetime.fromisoformat(event.ts)
        )
        if measurement is not None and not (
            self.evaluation.start_us <= effective_us < self.evaluation.end_us
        ):
            return
        yield Event(installation, effective_us, topic, partition, offset, measurement)


class EffectiveTime(TimestampAssigner):  # type: ignore[misc]
    def extract_timestamp(self, value: Event, record_timestamp: int) -> int:
        return value.effective_us // 1000


def partition_index(partition: int, parallelism: int) -> int:
    if not 0 <= partition < parallelism:
        raise ValueError("Kafka partition count changed. Submit a new evaluation job.")
    return partition


class EnergyWindows(KeyedProcessFunction):  # type: ignore[misc]
    def __init__(
        self, profiles: dict[str, InstallationProfile], evaluation: Evaluation
    ) -> None:
        self.profiles = profiles
        self.evaluation = evaluation

    def open(self, runtime_context: Any) -> None:
        self.cursor = runtime_context.get_state(
            ValueStateDescriptor("minute-cursor-v1", Types.PICKLED_BYTE_ARRAY())
        )
        self.pending = runtime_context.get_map_state(
            MapStateDescriptor(
                "open-minutes-v1", Types.LONG(), Types.PICKLED_BYTE_ARRAY()
            )
        )
        self.late = runtime_context.get_metrics_group().counter("late_measurements")

    def process_element(self, event: Event, ctx: Any) -> Iterator[Row]:
        timers = ctx.timer_service()
        cursor: Cursor | None = self.cursor.value()
        if cursor is None:
            cursor = Cursor(minute_start(self.evaluation.start_us))
            self.cursor.update(cursor)
            timers.register_event_time_timer(
                self.evaluation.closing_timer(cursor.window_us)
            )

        if event.measurement is not None:
            watermark = timers.current_watermark()
            if cursor.is_late(event.effective_us, watermark):
                self.late.inc()
                LOG.warning(
                    "SOLY_ENERGY_LATE topic=%s partition=%d offset=%d field=%s watermark_ms=%d",
                    event.topic,
                    event.partition,
                    event.offset,
                    "/valid_from"
                    if event.measurement.valid_from is not None
                    else "/ts",
                    watermark,
                )
            else:
                window = minute_start(event.effective_us)
                pending: Pending = self.pending.get(window) or {}
                remember(pending, event.measurement, event.effective_us)
                self.pending.put(window, pending)
        return iter(())

    def on_timer(self, timestamp: int, ctx: Any) -> Iterator[Row]:
        timers = ctx.timer_service()
        watermark = max(timestamp, timers.current_watermark())
        cursor: Cursor = self.cursor.value()
        profile = self.profiles[ctx.get_current_key()]
        while cursor.window_us < self.evaluation.end_us:
            closing = self.evaluation.closing_timer(cursor.window_us)
            if closing > watermark:
                timers.register_event_time_timer(closing)
                break
            pending: Pending = self.pending.get(cursor.window_us) or {}
            result = evaluate_window(self.evaluation, cursor, profile, pending)
            self.pending.remove(cursor.window_us)
            next_window = cursor.window_us + MINUTE_US
            following = next_window < self.evaluation.end_us
            self.cursor.update(
                Cursor(next_window, result.next_state if following else None)
            )
            yield from (
                Row(*row)
                for row in result_rows(self.evaluation, cursor.window_us, result)
            )
            cursor = Cursor(next_window, result.next_state)


def partition_count(broker: str, topic: str) -> int:
    jvm = get_gateway().jvm
    props = jvm.java.util.Properties()
    props.setProperty("bootstrap.servers", broker)
    admin = jvm.org.apache.kafka.clients.admin.Admin.create(props)
    try:
        result = admin.describeTopics(jvm.java.util.Collections.singletonList(topic))
        description = (
            result.topicNameValues()
            .get(topic)
            .get(20, jvm.java.util.concurrent.TimeUnit.SECONDS)
        )
        return int(description.partitions().size())
    finally:
        admin.close(jvm.java.time.Duration.ofSeconds(2))


def make_sink(
    table_env: StreamTableEnvironment, url: str, user: str, password: str
) -> None:
    schema = Schema.new_builder()
    for name, kind in zip(COLUMNS, JDBC_TYPES, strict=True):
        schema.column(name, kind + (" NOT NULL" if name in PK else ""))
    table_env.create_temporary_table(
        "energy_sink",
        TableDescriptor.for_connector("jdbc")
        .schema(schema.primary_key(*PK).build())
        .option("url", url)
        .option("table-name", "soly_energy_windows_v1")
        .option("driver", "org.postgresql.Driver")
        .option("username", user)
        .option("password", password)
        .option("sink.buffer-flush.interval", "1s")
        .build(),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--broker", default="kafka:19092")
    parser.add_argument("--profile", type=Path, action="append", required=True)
    parser.add_argument("--evaluation-id", required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--disorder-ms", type=int, default=30_000)
    parser.add_argument("--watermark-interval-ms", type=int, default=200)
    parser.add_argument("--idle-timeout-ms", type=int, default=60_000)
    args = parser.parse_args()
    jdbc_vars = (
        "SOLY_ENERGY_JDBC_URL",
        "SOLY_ENERGY_JDBC_USER",
        "SOLY_ENERGY_JDBC_PASSWORD",
    )
    for name in jdbc_vars:
        if not os.environ.get(name):
            parser.error(f"Set {name} before submitting the job.")
    try:
        start, end = (
            datetime.fromisoformat(args.start),
            datetime.fromisoformat(args.end),
        )
        evaluation = Evaluation(args.evaluation_id, epoch_us(start), epoch_us(end))
        profiles = read_profiles(args.profile)
    except (OSError, ValueError, TypeError) as error:
        parser.error(str(error))
    if (
        args.disorder_ms < 0
        or min(args.watermark_interval_ms, args.idle_timeout_ms) <= 0
    ):
        parser.error(
            "Disorder must be nonnegative and watermark/idle intervals positive."
        )

    env = StreamExecutionEnvironment.get_execution_environment()
    partitions = partition_count(args.broker, args.topic)
    env.set_parallelism(partitions)
    env.enable_checkpointing(10_000, CheckpointingMode.AT_LEAST_ONCE)
    env.get_config().set_auto_watermark_interval(args.watermark_interval_ms)
    table_env = StreamTableEnvironment.create(env)
    config = table_env.get_config()
    config.set("pipeline.name", f"Soly energy {args.topic}")
    config.set("python.fn-execution.bundle.time", "100")
    create_source(
        table_env, args.broker, args.topic, args.group_id, fixed_partitions=True
    )
    source = table_env.to_data_stream(table_env.from_path("transport_source"))
    validated = source.flat_map(ValidateEnergyEvent(profiles, evaluation)).uid(
        "energy-validate-v1"
    )

    # The timestamp-extraction and watermark operators inherit env parallelism.
    strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_millis(args.disorder_ms)
        )
        .with_idleness(Duration.of_millis(args.idle_timeout_ms))
        .with_timestamp_assigner(EffectiveTime())
    )
    watermarked = (
        validated.partition_custom(partition_index, lambda event: event.partition)
        .assign_timestamps_and_watermarks(strategy)
        .name("Energy partition watermarks")
        .uid("energy-partition-watermarks-v1")
    )
    types = {
        "STRING": Types.STRING(),
        "BYTES": Types.PRIMITIVE_ARRAY(Types.BYTE()),
        "BIGINT": Types.LONG(),
        "INT": Types.INT(),
        "BOOLEAN": Types.BOOLEAN(),
        "DECIMAL(38,12)": Types.STRING(),
    }
    output = (
        watermarked.key_by(lambda event: event.installation, key_type=Types.STRING())
        .process(
            EnergyWindows(profiles, evaluation),
            output_type=Types.ROW_NAMED(
                list(COLUMNS), [types[kind] for kind in JDBC_TYPES]
            ),
        )
        .name("Energy UTC windows")
        .uid("energy-windows-v1")
    )
    make_sink(table_env, *(os.environ[name] for name in jdbc_vars))
    table_env.create_temporary_view(
        "energy_results", table_env.from_data_stream(output)
    )
    fields = [
        f"CAST({name} AS {kind})" if kind == "DECIMAL(38,12)" else name
        for name, kind in zip(COLUMNS, JDBC_TYPES, strict=True)
    ]
    table_env.execute_sql(
        f"INSERT INTO energy_sink SELECT {', '.join(fields)} FROM energy_results"
    )


if __name__ == "__main__":
    main()
