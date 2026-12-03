import logging
import time
from datetime import datetime, timezone
from cassandra.cluster import Cluster, Session
from cassandra.query import BatchStatement, BatchType, dict_factory

logger = logging.getLogger(__name__)


class CassandraRepository:
    def __init__(self, hosts: list[str], port: int, keyspace: str):
        self.hosts = hosts
        self.port = port
        self.keyspace = keyspace
        self.cluster: Cluster | None = None
        self.session: Session | None = None
        self._prepared: dict[str, object] = {}

    def connect(self, retries: int = 15, delay: float = 3.0) -> None:
        for attempt in range(1, retries + 1):
            try:
                self.cluster = Cluster(contact_points=self.hosts, port=self.port)
                self.session = self.cluster.connect(self.keyspace)
                self.session.row_factory = dict_factory
                self._prepare_statements()
                logger.info("Connected to Cassandra keyspace '%s'", self.keyspace)
                return
            except Exception as exc:
                logger.warning(
                    "Cassandra connection attempt %d/%d failed: %s", attempt, retries, exc
                )
                time.sleep(delay)
        raise RuntimeError("Could not connect to Cassandra after retries")

    def _prepare_statements(self) -> None:
        assert self.session is not None
        self._prepared = {
            "check_event": self.session.prepare(
                "SELECT event_id FROM processed_events WHERE event_id = ?"
            ),
            "insert_processed_event": self.session.prepare(
                """
                INSERT INTO processed_events
                (event_id, event_type, kafka_partition, kafka_offset, processed_at)
                VALUES (?, ?, ?, ?, ?)
                """
            ),
            "get_product_zone": self.session.prepare(
                """
                SELECT product_id, zone_id, available_quantity, reserved_quantity, last_event_timestamp
                FROM inventory_by_product_zone
                WHERE product_id = ? AND zone_id = ?
                """
            ),
            "get_all_zones_for_product": self.session.prepare(
                """
                SELECT product_id, zone_id, available_quantity, reserved_quantity, last_event_timestamp
                FROM inventory_by_product_zone
                WHERE product_id = ?
                """
            ),
            "get_product_total": self.session.prepare(
                """
                SELECT product_id, total_available, total_reserved, last_event_timestamp
                FROM inventory_by_product
                WHERE product_id = ?
                """
            ),
            "upsert_product_zone": self.session.prepare(
                """
                INSERT INTO inventory_by_product_zone
                (product_id, zone_id, available_quantity, reserved_quantity, last_event_timestamp, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """
            ),
            "upsert_zone_product": self.session.prepare(
                """
                INSERT INTO inventory_by_zone
                (zone_id, product_id, available_quantity, reserved_quantity, last_event_timestamp, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """
            ),
            "upsert_product_total": self.session.prepare(
                """
                INSERT INTO inventory_by_product
                (product_id, total_available, total_reserved, last_event_timestamp, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """
            ),
            "get_order": self.session.prepare(
                """
                SELECT order_id, status, items_json, last_event_timestamp, created_at, updated_at
                FROM orders
                WHERE order_id = ?
                """
            ),
            "insert_order": self.session.prepare(
                """
                INSERT INTO orders
                (order_id, status, items_json, last_event_timestamp, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """
            ),
            "update_order_status": self.session.prepare(
                """
                UPDATE orders
                SET status = ?, last_event_timestamp = ?, updated_at = ?
                WHERE order_id = ?
                """
            ),
            "insert_history": self.session.prepare(
                """
                INSERT INTO event_history
                (product_id, event_time, event_id, event_type, zone_id, from_zone_id, to_zone_id, quantity, order_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """
            ),
        }

    def create_logged_batch(self) -> BatchStatement:
        """Creates a Cassandra LOGGED batch for atomic multi-table updates."""
        return BatchStatement(batch_type=BatchType.LOGGED)

    def execute_batch(self, batch: BatchStatement) -> None:
        assert self.session is not None
        self.session.execute(batch)

    def is_event_processed(self, event_id: str) -> bool:
        assert self.session is not None
        row = self.session.execute(self._prepared["check_event"], (event_id,)).one()
        return row is not None

    def mark_event_processed(
        self, event_id: str, event_type: str, partition: int, offset: int
    ) -> None:
        assert self.session is not None
        now = datetime.now(timezone.utc)
        self.session.execute(
            self._prepared["insert_processed_event"],
            (event_id, event_type, partition, offset, now),
        )

    def add_processed_event_to_batch(
        self,
        batch: BatchStatement,
        event_id: str,
        event_type: str,
        partition: int,
        offset: int,
    ) -> None:
        now = datetime.now(timezone.utc)
        batch.add(
            self._prepared["insert_processed_event"],
            (event_id, event_type, partition, offset, now),
        )

    def get_product_zone(self, product_id: str, zone_id: str) -> dict:
        assert self.session is not None
        row = self.session.execute(
            self._prepared["get_product_zone"], (product_id, zone_id)
        ).one()
        if row is None:
            return {
                "product_id": product_id,
                "zone_id": zone_id,
                "available_quantity": 0,
                "reserved_quantity": 0,
                "last_event_timestamp": None,
            }
        return row

    def get_zones_for_product(self, product_id: str) -> list[dict]:
        assert self.session is not None
        rows = self.session.execute(
            self._prepared["get_all_zones_for_product"], (product_id,)
        )
        return list(rows)

    def get_product_total(self, product_id: str) -> dict:
        assert self.session is not None
        row = self.session.execute(
            self._prepared["get_product_total"], (product_id,)
        ).one()
        if row is None:
            return {
                "product_id": product_id,
                "total_available": 0,
                "total_reserved": 0,
                "last_event_timestamp": None,
            }
        return row

    def add_zone_inventory_to_batch(
        self,
        batch: BatchStatement,
        product_id: str,
        zone_id: str,
        zone_available: int,
        zone_reserved: int,
        event_ts: datetime,
    ) -> None:
        """Adds synchronized writes for both zone-level tables into the logged batch."""
        now = datetime.now(timezone.utc)
        batch.add(
            self._prepared["upsert_product_zone"],
            (product_id, zone_id, zone_available, zone_reserved, event_ts, now),
        )
        batch.add(
            self._prepared["upsert_zone_product"],
            (zone_id, product_id, zone_available, zone_reserved, event_ts, now),
        )

    def add_product_total_to_batch(
        self,
        batch: BatchStatement,
        product_id: str,
        total_available: int,
        total_reserved: int,
        event_ts: datetime,
    ) -> None:
        """Adds the aggregated product inventory write into the logged batch."""
        now = datetime.now(timezone.utc)
        batch.add(
            self._prepared["upsert_product_total"],
            (product_id, total_available, total_reserved, event_ts, now),
        )

    def get_order(self, order_id: str) -> dict | None:
        assert self.session is not None
        return self.session.execute(self._prepared["get_order"], (order_id,)).one()

    def add_create_order_to_batch(
        self,
        batch: BatchStatement,
        order_id: str,
        status: str,
        items_json: str,
        event_ts: datetime,
    ) -> None:
        now = datetime.now(timezone.utc)
        batch.add(
            self._prepared["insert_order"],
            (order_id, status, items_json, event_ts, now, now),
        )

    def add_update_order_status_to_batch(
        self,
        batch: BatchStatement,
        order_id: str,
        status: str,
        event_ts: datetime,
    ) -> None:
        now = datetime.now(timezone.utc)
        batch.add(
            self._prepared["update_order_status"],
            (status, event_ts, now, order_id),
        )

    def add_history_to_batch(
        self,
        batch: BatchStatement,
        product_id: str,
        event_id: str,
        event_type: str,
        event_ts: datetime,
        zone_id: str | None = None,
        from_zone_id: str | None = None,
        to_zone_id: str | None = None,
        quantity: int | None = None,
        order_id: str | None = None,
    ) -> None:
        batch.add(
            self._prepared["insert_history"],
            (
                product_id,
                event_ts,
                event_id,
                event_type,
                zone_id,
                from_zone_id,
                to_zone_id,
                quantity,
                order_id,
            ),
        )

    def close(self) -> None:
        if self.cluster:
            self.cluster.shutdown()
