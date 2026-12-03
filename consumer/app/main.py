import base64
import json
import logging
import signal
import time
import traceback
from datetime import datetime, timezone
from confluent_kafka import Consumer, Producer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField, SerializationError

from app.config import settings
from app.db import CassandraRepository
from app.handlers import WarehouseEventProcessor, EventValidationError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("warehouse-consumer")

running = True


def _handle_sigterm(signum, frame):
    global running
    logger.info("Shutdown signal received (%s), stopping consumer gracefully...", signum)
    running = False


def ensure_topics_exist() -> None:
    admin = AdminClient({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS})
    metadata = admin.list_topics(timeout=10)
    topics_to_create = []
    for topic_name in [settings.KAFKA_TOPIC, settings.KAFKA_DLQ_TOPIC]:
        if topic_name not in metadata.topics:
            topics_to_create.append(
                NewTopic(topic=topic_name, num_partitions=3, replication_factor=1)
            )
    if topics_to_create:
        futures = admin.create_topics(topics_to_create)
        for topic, fut in futures.items():
            try:
                fut.result()
                logger.info("Created Kafka topic '%s'", topic)
            except Exception as exc:
                logger.warning("Topic creation notice for '%s': %s", topic, exc)


def publish_to_dlq(
    dlq_producer: Producer,
    msg_key: bytes | None,
    original_event: dict | str | None,
    error_reason: str,
    error_code: str,
    partition: int,
    offset: int,
    stacktrace: str | None = None,
) -> None:
    """Publishes a structured error record to the Dead Letter Queue topic."""
    dlq_record = {
        "original_event": original_event,
        "error_reason": error_reason,
        "error_code": error_code,
        "failed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "kafka_metadata": {
            "partition": partition,
            "offset": offset,
        },
    }
    if stacktrace:
        dlq_record["stacktrace"] = stacktrace

    dlq_producer.produce(
        topic=settings.KAFKA_DLQ_TOPIC,
        key=msg_key,
        value=json.dumps(dlq_record).encode("utf-8"),
    )
    dlq_producer.flush(5)
    logger.warning(
        "Event sent to DLQ topic '%s': error_code=%s partition=%d offset=%d reason=%s",
        settings.KAFKA_DLQ_TOPIC,
        error_code,
        partition,
        offset,
        error_reason,
    )


def main() -> None:
    signal.signal(signal.SIGINT, _handle_sigterm)
    signal.signal(signal.SIGTERM, _handle_sigterm)

    ensure_topics_exist()

    with open(settings.AVRO_SCHEMA_PATH, "r", encoding="utf-8") as f:
        schema_str = f.read()

    schema_registry_client = SchemaRegistryClient({"url": settings.SCHEMA_REGISTRY_URL})
    avro_deserializer = AvroDeserializer(
        schema_registry_client=schema_registry_client,
        schema_str=schema_str,
    )

    repo = CassandraRepository(
        hosts=settings.CASSANDRA_HOSTS,
        port=settings.CASSANDRA_PORT,
        keyspace=settings.CASSANDRA_KEYSPACE,
    )
    repo.connect()
    processor = WarehouseEventProcessor(repo)

    dlq_producer = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS})

    consumer_conf = {
        "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
        "group.id": settings.KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        # At-least-once semantics: disable auto commit and commit only after Cassandra write or DLQ routing
        "enable.auto.commit": False,
    }
    consumer = Consumer(consumer_conf)
    consumer.subscribe([settings.KAFKA_TOPIC])

    logger.info(
        "Consumer started: topic=%s group_id=%s",
        settings.KAFKA_TOPIC,
        settings.KAFKA_GROUP_ID,
    )

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka consumer error: %s", msg.error())
                continue

            partition = msg.partition()
            offset = msg.offset()
            event = None

            try:
                event = avro_deserializer(
                    msg.value(),
                    SerializationContext(msg.topic(), MessageField.VALUE),
                )
                if event is None:
                    raise EventValidationError(
                        "Deserialized event payload is empty",
                        error_code="DESERIALIZATION_ERROR",
                    )

                logger.info(
                    "Received event: event_id=%s event_type=%s partition=%d offset=%d",
                    event.get("event_id"),
                    event.get("event_type"),
                    partition,
                    offset,
                )

                processor.process(event=event, partition=partition, offset=offset)

                # Commit offset strictly after successful atomic persistence in Cassandra
                consumer.commit(message=msg, asynchronous=False)
                logger.info(
                    "Offset committed: event_id=%s partition=%d offset=%d",
                    event.get("event_id"),
                    partition,
                    offset,
                )

            except SerializationError as ser_err:
                raw_payload = (
                    base64.b64encode(msg.value()).decode("ascii") if msg.value() else None
                )
                publish_to_dlq(
                    dlq_producer=dlq_producer,
                    msg_key=msg.key(),
                    original_event={"raw_base64": raw_payload},
                    error_reason=f"Avro deserialization failed: {ser_err}",
                    error_code="DESERIALIZATION_ERROR",
                    partition=partition,
                    offset=offset,
                    stacktrace=traceback.format_exc(),
                )
                consumer.commit(message=msg, asynchronous=False)

            except EventValidationError as val_err:
                publish_to_dlq(
                    dlq_producer=dlq_producer,
                    msg_key=msg.key(),
                    original_event=event,
                    error_reason=str(val_err),
                    error_code=val_err.error_code,
                    partition=partition,
                    offset=offset,
                )
                consumer.commit(message=msg, asynchronous=False)

            except Exception as exc:
                # Transient infrastructure error: do not commit offset so the message will be retried
                logger.exception(
                    "Transient processing error at partition=%d offset=%d (offset not committed): %s",
                    partition,
                    offset,
                    exc,
                )
                time.sleep(2.0)

    finally:
        consumer.close()
        repo.close()
        logger.info("Consumer stopped cleanly.")


if __name__ == "__main__":
    main()
