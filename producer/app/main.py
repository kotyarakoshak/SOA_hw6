from datetime import datetime, timezone
import uuid
from typing import Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from cassandra.cluster import Cluster
from cassandra.query import dict_factory

from app.config import settings
from app.kafka_producer import WarehouseAvroProducer

app = FastAPI(
    title="WMS Producer and Query Service",
    description="Publishes Avro warehouse events to Kafka and queries state from Cassandra",
    version="1.1.0",
)

producer: WarehouseAvroProducer | None = None
cassandra_session = None


class OrderItemModel(BaseModel):
    product_id: str
    zone_id: Optional[str] = None
    quantity: int


class WarehouseEventRequest(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str
    timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    product_id: Optional[str] = None
    zone_id: Optional[str] = None
    from_zone_id: Optional[str] = None
    to_zone_id: Optional[str] = None
    quantity: Optional[int] = None
    counted_quantity: Optional[int] = None
    order_id: Optional[str] = None
    items: Optional[list[OrderItemModel]] = None


@app.on_event("startup")
def startup_event():
    global producer, cassandra_session
    producer = WarehouseAvroProducer()
    cluster = Cluster(contact_points=settings.CASSANDRA_HOSTS, port=settings.CASSANDRA_PORT)
    cassandra_session = cluster.connect(settings.CASSANDRA_KEYSPACE)
    cassandra_session.row_factory = dict_factory


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/events")
def publish_event(payload: WarehouseEventRequest):
    assert producer is not None
    event_dict = payload.model_dump()
    try:
        meta = producer.send_event(event_dict)
        return {"status": "published", "event": event_dict, "kafka": meta}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/inventory/product/{product_id}/zone/{zone_id}")
def get_inventory_by_product_zone(product_id: str, zone_id: str):
    assert cassandra_session is not None
    row = cassandra_session.execute(
        "SELECT * FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s",
        (product_id, zone_id),
    ).one()
    return row or {
        "product_id": product_id,
        "zone_id": zone_id,
        "available_quantity": 0,
        "reserved_quantity": 0,
    }


@app.get("/inventory/product/{product_id}")
def get_inventory_by_product(product_id: str):
    assert cassandra_session is not None
    row = cassandra_session.execute(
        "SELECT * FROM inventory_by_product WHERE product_id = %s",
        (product_id,),
    ).one()
    return row or {"product_id": product_id, "total_available": 0, "total_reserved": 0}


@app.get("/inventory/zone/{zone_id}")
def get_inventory_by_zone(zone_id: str):
    assert cassandra_session is not None
    rows = cassandra_session.execute(
        "SELECT * FROM inventory_by_zone WHERE zone_id = %s",
        (zone_id,),
    )
    return list(rows)
