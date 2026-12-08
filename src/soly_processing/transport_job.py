"""Submit the streaming Kafka-to-PostgreSQL transport job."""

import argparse
import logging
import os
from collections.abc import Iterator

from pyflink.metrics import Counter  # type: ignore[import-untyped]
from pyflink.table import (  # type: ignore[import-untyped]
    DataTypes,
    EnvironmentSettings,
    Schema,
    TableDescriptor,
    TableEnvironment,
)
from pyflink.table.udf import FunctionContext, TableFunction, udtf  # type: ignore[import-untyped]

from soly_processing.transport import RejectedRecord, TransportEvent, validate_record

LOG = logging.getLogger(__name__)


class ValidateRecord(TableFunction):  # type: ignore[misc]
    def is_deterministic(self) -> bool:
        # Each invocation reports diagnostics for its own Kafka position.
        return False

    def open(self, function_context: FunctionContext) -> None:
        self.rejected: Counter = function_context.get_metric_group().counter(
            "rejected_records"
        )

    def eval(
        self,
        key: bytes | None,
        payload: bytes | None,
        topic: str,
        partition: int,
        offset: int,
    ) -> Iterator[TransportEvent]:
        try:
            event = validate_record(key, payload)
        except RejectedRecord as error:
            self.rejected.inc()
            LOG.warning(
                "SOLY_TRANSPORT_REJECT code=%s topic=%s partition=%d offset=%d field=%s",
                error.code,
                topic,
                partition,
                offset,
                error.pointer,
            )
            return
        yield event


def create_source(
    table_env: TableEnvironment,
    broker: str,
    topic: str,
    group: str,
    *,
    fixed_partitions: bool = False,
) -> None:
    schema = (
        Schema.new_builder()
        .column("record_key", DataTypes.BYTES())
        .column("payload", DataTypes.BYTES())
        .column_by_metadata("source_topic", DataTypes.STRING(), "topic", True)
        .column_by_metadata("source_partition", DataTypes.INT(), "partition", True)
        .column_by_metadata("source_offset", DataTypes.BIGINT(), "offset", True)
        .build()
    )
    descriptor = (
        TableDescriptor.for_connector("kafka")
        .schema(schema)
        .option("topic", topic)
        .option("properties.bootstrap.servers", broker)
        .option("properties.group.id", group)
        .option("scan.startup.mode", "earliest-offset")
        .option("key.format", "raw")
        .option("key.fields", "record_key")
        .option("value.format", "raw")
        .option("value.fields-include", "EXCEPT_KEY")
    )
    if fixed_partitions:
        descriptor.option("scan.topic-partition-discovery.interval", "0 ms")
    table_env.create_temporary_table("transport_source", descriptor.build())


def create_sink(
    table_env: TableEnvironment, url: str, user: str, password: str
) -> None:
    schema = (
        Schema.new_builder()
        .column("source_topic", DataTypes.STRING().not_null())
        .column("source_partition", DataTypes.INT().not_null())
        .column("source_offset", DataTypes.BIGINT().not_null())
        .column("schema_version", DataTypes.INT().not_null())
        .column("event_type", DataTypes.STRING())
        .column("installation_id", DataTypes.BYTES())
        .column("ts", DataTypes.STRING())
        .column("entity_id", DataTypes.BYTES())
        .column("raw_state", DataTypes.BYTES())
        .column("measurement_kind", DataTypes.STRING())
        .column("valid_from", DataTypes.STRING())
        .primary_key("source_topic", "source_partition", "source_offset")
        .build()
    )
    table_env.create_temporary_table(
        "transport_sink",
        TableDescriptor.for_connector("jdbc")
        .schema(schema)
        .option("url", url)
        .option("table-name", "soly_transport_events")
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
    args = parser.parse_args()
    jdbc_vars = (
        "SOLY_TRANSPORT_JDBC_URL",
        "SOLY_TRANSPORT_JDBC_USER",
        "SOLY_TRANSPORT_JDBC_PASSWORD",
    )
    for name in jdbc_vars:
        if not os.environ.get(name):
            parser.error(f"Set {name} before submitting the job.")
    table_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = table_env.get_config()
    config.set("pipeline.name", f"Soly transport {args.topic}")
    config.set("execution.checkpointing.interval", "10s")
    config.set("execution.checkpointing.mode", "AT_LEAST_ONCE")
    config.set("parallelism.default", "1")
    create_source(table_env, args.broker, args.topic, args.group_id)
    create_sink(table_env, *(os.environ[name] for name in jdbc_vars))
    table_env.create_temporary_system_function(
        "validate_transport",
        udtf(
            ValidateRecord(),
            input_types=["BYTES", "BYTES", "STRING", "INT", "BIGINT"],
            result_types=[
                "STRING",
                "BYTES",
                "STRING",
                "BYTES",
                "BYTES",
                "STRING",
                "STRING",
            ],
        ),
    )
    table_env.execute_sql("""
        INSERT INTO transport_sink
        SELECT source_topic, source_partition, source_offset, 1,
               event_type, installation_id, ts, entity_id, raw_state,
               measurement_kind, valid_from
        FROM transport_source,
             LATERAL TABLE(validate_transport(
                 record_key, payload, source_topic, source_partition, source_offset
             )) AS event(event_type, installation_id, ts, entity_id, raw_state,
                         measurement_kind, valid_from)
    """)


if __name__ == "__main__":
    main()
