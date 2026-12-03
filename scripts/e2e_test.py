"""
Scenario 1: Basic warehouse lifecycle
Scenario 2: Idempotency
Scenario 3: Multi-table consistency via Cassandra logged batch
Scenario 4: Out-of-order event handling by timestamp
Scenario 5: Dead Letter Queue routing for invalid events
"""


import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from cassandra.cluster import Cluster
from cassandra.query import dict_factory
from confluent_kafka import Consumer, KafkaError

sys.path.insert(0, "/app")
from app.kafka_producer import WarehouseAvroProducer


def wait_until(predicate, timeout: float = 15.0, interval: float = 0.5, desc: str = ""):
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            if predicate():
                return
        except AssertionError as exc:
            last_err = exc
        time.sleep(interval)
    raise AssertionError(f"Timeout waiting for condition ({desc}): {last_err}")


def make_event(
    event_type: str,
    event_id: str | None = None,
    timestamp: str | None = None,
    **kwargs,
) -> dict:
    base = {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": timestamp or datetime.now(timezone.utc).isoformat(),
        "product_id": None,
        "zone_id": None,
        "from_zone_id": None,
        "to_zone_id": None,
        "quantity": None,
        "counted_quantity": None,
        "order_id": None,
        "items": None,
    }
    base.update(kwargs)
    return base


def wait_for_dlq_event(
    bootstrap_servers: str, dlq_topic: str, expected_event_id: str, timeout: float = 15.0
) -> dict:
    dlq_consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"e2e-dlq-verifier-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    dlq_consumer.subscribe([dlq_topic])
    deadline = time.time() + timeout
    try:
        while time.time() < deadline:
            msg = dlq_consumer.poll(timeout=0.5)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"DLQ consumer error: {msg.error()}")
            payload = json.loads(msg.value().decode("utf-8"))
            original = payload.get("original_event") or {}
            if original.get("event_id") == expected_event_id:
                return payload
        raise AssertionError(
            f"Did not receive event_id {expected_event_id} in DLQ topic {dlq_topic}"
        )
    finally:
        dlq_consumer.close()


def main():
    hosts = os.getenv("CASSANDRA_HOSTS", "cassandra").split(",")
    port = int(os.getenv("CASSANDRA_PORT", "9042"))
    keyspace = os.getenv("CASSANDRA_KEYSPACE", "warehouse")
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")

    cluster = Cluster(contact_points=hosts, port=port)
    session = cluster.connect(keyspace)
    session.row_factory = dict_factory

    producer = WarehouseAvroProducer()

    #resetting Cassandra tables before running E2E scenarios

    for table in [
        "inventory_by_product_zone",
        "inventory_by_product",
        "inventory_by_zone",
        "orders",
        "processed_events",
        "event_history",
    ]:
        session.execute(f"TRUNCATE {table}")

    # scenario 1: Basic warehouse lifecycle
    print("\nScenario 1: Basic warehouse lifecycle")

    producer.send_event(
        make_event("PRODUCT_RECEIVED", product_id="SKU-001", zone_id="ZONE-A", quantity=100)
    )

    def check_s1_step_3_4():
        pz = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"
        ).one()
        tot = session.execute(
            "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"
        ).one()
        assert pz is not None and pz["available_quantity"] == 100
        assert tot is not None and tot["total_available"] == 100
        return True

    wait_until(check_s1_step_3_4, desc="Scenario 1 Steps 3-4: SKU-001 received 100 in ZONE-A")
    print("[PASS] Steps 2-4: PRODUCT_RECEIVED updated ZONE-A available to 100 and total_available to 100")

    producer.send_event(
        make_event("PRODUCT_RESERVED", product_id="SKU-001", zone_id="ZONE-A", quantity=30)
    )

    def check_s1_step_6():
        pz = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"
        ).one()
        assert pz["available_quantity"] == 70 and pz["reserved_quantity"] == 30
        return True

    wait_until(check_s1_step_6, desc="Scenario 1 Step 6: available 70, reserved 30")
    print("[PASS] Steps 5-6: PRODUCT_RESERVED updated available to 70 and reserved to 30")

    producer.send_event(
        make_event(
            "PRODUCT_MOVED",
            product_id="SKU-001",
            from_zone_id="ZONE-A",
            to_zone_id="ZONE-B",
            quantity=20,
        )
    )

    def check_s1_step_8():
        za = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"
        ).one()
        zb = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-B'"
        ).one()
        assert za["available_quantity"] == 50
        assert zb is not None and zb["available_quantity"] == 20
        return True

    wait_until(check_s1_step_8, desc="Scenario 1 Step 8: ZONE-A 50, ZONE-B 20")
    print("[PASS] Steps 7-8: PRODUCT_MOVED updated ZONE-A available to 50 and ZONE-B available to 20")

    producer.send_event(
        make_event("PRODUCT_SHIPPED", product_id="SKU-001", zone_id="ZONE-A", quantity=10)
    )

    def check_s1_step_10():
        za = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"
        ).one()
        assert za["available_quantity"] == 40
        return True

    wait_until(check_s1_step_10, desc="Scenario 1 Step 10: ZONE-A available 40")
    print("[PASS] Steps 9-10: PRODUCT_SHIPPED updated ZONE-A available to 40")

    order_id = "ORD-1001"
    producer.send_event(
        make_event(
            "ORDER_CREATED",
            order_id=order_id,
            items=[{"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 15}],
        )
    )

    def check_s1_step_12():
        za = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"
        ).one()
        tot = session.execute(
            "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"
        ).one()
        assert za["reserved_quantity"] == 45 and tot["total_reserved"] == 45
        return True

    wait_until(check_s1_step_12, desc="Scenario 1 Step 12: reserved increased by 15 to 45")
    print("[PASS] Steps 11-12: ORDER_CREATED increased reserved by 15 (30 -> 45)")

    producer.send_event(make_event("ORDER_COMPLETED", order_id=order_id))

    def check_s1_step_14():
        za = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"
        ).one()
        tot = session.execute(
            "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"
        ).one()
        order = session.execute(
            f"SELECT * FROM orders WHERE order_id='{order_id}'"
        ).one()
        assert za["reserved_quantity"] == 30 and tot["total_reserved"] == 30
        assert order["status"] == "COMPLETED"
        return True

    wait_until(check_s1_step_14, desc="Scenario 1 Step 14: reserved decreased by 15 to 30")
    print("[PASS] Steps 13-14: ORDER_COMPLETED decreased reserved by 15 (45 -> 30) and marked order COMPLETED")

    # Scenario 2: Idempotency
    print("\n Scenario 2: Idempotency")

    dup_event_id = f"evt-idempotency-sku002-{uuid.uuid4()}"
    dup_event = make_event(
        "PRODUCT_RECEIVED",
        event_id=dup_event_id,
        product_id="SKU-002",
        zone_id="ZONE-A",
        quantity=50,
    )

    producer.send_event(dup_event)

    def check_s2_step_2():
        pz = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A'"
        ).one()
        assert pz is not None and pz["available_quantity"] == 50
        return True

    wait_until(check_s2_step_2, desc="Scenario 2 Step 2: SKU-002 available 50")
    print("[PASS] Steps 1-2: SKU-002 received, available is 50")

    producer.send_event(dup_event)
    time.sleep(2.0)

    pz_after = session.execute(
        "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A'"
    ).one()
    tot_after = session.execute(
        "SELECT * FROM inventory_by_product WHERE product_id='SKU-002'"
    ).one()
    assert pz_after["available_quantity"] == 50, f"Expected 50, got {pz_after['available_quantity']}"
    assert tot_after["total_available"] == 50, f"Expected 50, got {tot_after['total_available']}"
    print("[PASS] Steps 3-4: Duplicate event with same event_id ignored, available remains 50")

    # Scenario 3: Consistency across denormalized tables
    print("\n Scenario 3: Multi-table consistency via Cassandra logged batch")

    producer.send_event(
        make_event("PRODUCT_RECEIVED", product_id="SKU-003", zone_id="ZONE-A", quantity=100)
    )

    def check_s3():
        pz = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-003' AND zone_id='ZONE-A'"
        ).one()
        tot = session.execute(
            "SELECT * FROM inventory_by_product WHERE product_id='SKU-003'"
        ).one()
        zone_rows = list(
            session.execute("SELECT * FROM inventory_by_zone WHERE zone_id='ZONE-A'")
        )
        sku3_in_zone = next((r for r in zone_rows if r["product_id"] == "SKU-003"), None)
        assert pz is not None and pz["available_quantity"] == 100
        assert tot is not None and tot["total_available"] == 100
        assert sku3_in_zone is not None and sku3_in_zone["available_quantity"] == 100
        return True

    wait_until(check_s3, desc="Scenario 3: Consistent state across all three tables for SKU-003")
    print("[PASS] Steps 1-3: inventory_by_product_zone, inventory_by_product, and inventory_by_zone all show 100 for SKU-003")

    # Scenario 4: Out-of-order events
    print("\n Scenario 4: Out-of-order event handling")

    producer.send_event(
        make_event(
            "PRODUCT_RECEIVED",
            product_id="SKU-004",
            zone_id="ZONE-A",
            quantity=100,
            timestamp="2026-04-01T12:00:00Z",
        )
    )
    producer.send_event(
        make_event(
            "PRODUCT_SHIPPED",
            product_id="SKU-004",
            zone_id="ZONE-A",
            quantity=20,
            timestamp="2026-04-01T12:05:00Z",
        )
    )

    def check_s4_step_3():
        pz = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A'"
        ).one()
        tot = session.execute(
            "SELECT * FROM inventory_by_product WHERE product_id='SKU-004'"
        ).one()
        assert pz is not None and pz["available_quantity"] == 80
        assert tot is not None and tot["total_available"] == 80
        return True

    wait_until(check_s4_step_3, desc="Scenario 4 Step 3: SKU-004 available is 80 after 12:00 and 12:05")
    print("[PASS] Steps 1-3: SKU-004 received 100 (12:00) and shipped 20 (12:05), available is 80")

    producer.send_event(
        make_event(
            "PRODUCT_RECEIVED",
            product_id="SKU-004",
            zone_id="ZONE-A",
            quantity=50,
            timestamp="2026-04-01T12:02:00Z",
        )
    )
    time.sleep(2.0)

    pz_s4 = session.execute(
        "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A'"
    ).one()
    tot_s4 = session.execute(
        "SELECT * FROM inventory_by_product WHERE product_id='SKU-004'"
    ).one()
    assert pz_s4["available_quantity"] == 80, f"Expected 80, got {pz_s4['available_quantity']}"
    assert tot_s4["total_available"] == 80, f"Expected 80, got {tot_s4['total_available']}"
    print("[PASS] Steps 4-5: Stale event (12:02 < 12:05) ignored, available remains 80")

    # Scenario 5: Dead Letter Queue
    print("\n Scenario 5: Dead Letter Queue")

    bad_event_id = f"evt-invalid-sku005-{uuid.uuid4()}"
    producer.send_event(
        make_event(
            "PRODUCT_SHIPPED",
            event_id=bad_event_id,
            product_id="SKU-005",
            zone_id="ZONE-A",
            quantity=-5,
        )
    )

    dlq_record = wait_for_dlq_event(
        bootstrap_servers=bootstrap_servers,
        dlq_topic=dlq_topic,
        expected_event_id=bad_event_id,
    )
    assert dlq_record["original_event"]["event_id"] == bad_event_id
    assert dlq_record["original_event"]["quantity"] == -5
    assert dlq_record["error_code"] == "VALIDATION_ERROR"
    assert "-5" in dlq_record["error_reason"]
    assert "failed_at" in dlq_record
    assert "partition" in dlq_record["kafka_metadata"]
    assert "offset" in dlq_record["kafka_metadata"]
    print(
        f"[PASS] Steps 1-3: Invalid event routed to DLQ with code {dlq_record['error_code']} "
        f"and reason '{dlq_record['error_reason']}'"
    )

    producer.send_event(
        make_event(
            "PRODUCT_RECEIVED",
            product_id="SKU-005",
            zone_id="ZONE-A",
            quantity=40,
        )
    )

    def check_s5_step_5():
        pz = session.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-005' AND zone_id='ZONE-A'"
        ).one()
        tot = session.execute(
            "SELECT * FROM inventory_by_product WHERE product_id='SKU-005'"
        ).one()
        assert pz is not None and pz["available_quantity"] == 40
        assert tot is not None and tot["total_available"] == 40
        return True

    wait_until(check_s5_step_5, desc="Scenario 5 Step 5: Valid event after DLQ processed cleanly")
    print("[PASS] Steps 4-5: Consumer remained healthy and processed subsequent valid event (SKU-005 available is 40)")

    print("\n All E2E scenarios passed successfully")
    cluster.shutdown()


if __name__ == "__main__":
    main()
