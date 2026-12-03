import os


class Settings:
    KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    KAFKA_TOPIC: str = os.getenv("KAFKA_TOPIC", "warehouse-events")
    KAFKA_DLQ_TOPIC: str = os.getenv("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")
    KAFKA_GROUP_ID: str = os.getenv("KAFKA_GROUP_ID", "warehouse-state-consumer")
    SCHEMA_REGISTRY_URL: str = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    CASSANDRA_HOSTS: list[str] = os.getenv("CASSANDRA_HOSTS", "localhost").split(",")
    CASSANDRA_PORT: int = int(os.getenv("CASSANDRA_PORT", "9042"))
    CASSANDRA_KEYSPACE: str = os.getenv("CASSANDRA_KEYSPACE", "warehouse")
    AVRO_SCHEMA_PATH: str = os.getenv("AVRO_SCHEMA_PATH", "/app/schemas/warehouse_event.avsc")


settings = Settings()
