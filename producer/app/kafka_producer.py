import logging
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField, StringSerializer

from app.config import settings

logger = logging.getLogger("wms-producer")


class WarehouseAvroProducer:
    def __init__(self):
        with open(settings.AVRO_SCHEMA_PATH, "r", encoding="utf-8") as f:
            schema_str = f.read()

        schema_registry_client = SchemaRegistryClient({"url": settings.SCHEMA_REGISTRY_URL})
        self.avro_serializer = AvroSerializer(
            schema_registry_client=schema_registry_client,
            schema_str=schema_str,
        )
        self.key_serializer = StringSerializer("utf_8")
        self.producer = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS})

    def send_event(self, event: dict) -> dict:
        partition_key = event.get("product_id") or event.get("order_id") or event["event_id"]
        delivery_info = {}

        def _on_delivery(err, msg):
            if err is not None:
                logger.error("Failed to deliver event %s: %s", event["event_id"], err)
                delivery_info["error"] = str(err)
            else:
                logger.info(
                    "Published event_id=%s type=%s to topic=%s partition=%d offset=%d",
                    event["event_id"],
                    event["event_type"],
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )
                delivery_info["topic"] = msg.topic()
                delivery_info["partition"] = msg.partition()
                delivery_info["offset"] = msg.offset()

        self.producer.produce(
            topic=settings.KAFKA_TOPIC,
            key=self.key_serializer(partition_key),
            value=self.avro_serializer(
                event, SerializationContext(settings.KAFKA_TOPIC, MessageField.VALUE)
            ),
            on_delivery=_on_delivery,
        )
        self.producer.flush(10)

        if "error" in delivery_info:
            raise RuntimeError(delivery_info["error"])
        return delivery_info
