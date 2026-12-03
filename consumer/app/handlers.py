import json
import logging
from datetime import datetime, timezone
from cassandra.query import BatchStatement
from app.db import CassandraRepository

logger = logging.getLogger(__name__)


class EventValidationError(Exception):
    def __init__(self, message: str, error_code: str = "VALIDATION_ERROR"):
        super().__init__(message)
        self.error_code = error_code


def normalize_utc_ms(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.replace(microsecond=(dt.microsecond // 1000) * 1000)


def parse_event_timestamp(ts_value: str | None) -> datetime:
    if not ts_value or not isinstance(ts_value, str):
        raise EventValidationError("Missing or invalid timestamp", error_code="VALIDATION_ERROR")

    raw = ts_value.strip()
    dt = None
    try:
        iso_candidate = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
        dt = datetime.fromisoformat(iso_candidate)
    except ValueError:
        for fmt in ("%H:%M:%S", "%H:%M"):
            try:
                parsed_time = datetime.strptime(raw, fmt).time()
                today = datetime.now(timezone.utc).date()
                dt = datetime.combine(today, parsed_time, tzinfo=timezone.utc)
                break
            except ValueError:
                continue

    if dt is None:
        raise EventValidationError(
            f"Invalid timestamp format: {ts_value}", error_code="VALIDATION_ERROR"
        )
    normalized = normalize_utc_ms(dt)
    assert normalized is not None
    return normalized


def latest_timestamp(existing: datetime | None, candidate: datetime) -> datetime:
    norm_existing = normalize_utc_ms(existing)
    if norm_existing is None:
        return candidate
    return max(norm_existing, candidate)


class WarehouseEventProcessor:
    def __init__(self, repo: CassandraRepository):
        self.repo = repo

    def process(self, event: dict, partition: int, offset: int) -> bool:
        event_id = event.get("event_id")
        event_type = event.get("event_type")
        if not event_id or not event_type:
            raise EventValidationError(
                "Missing required event_id or event_type", error_code="VALIDATION_ERROR"
            )

        # Step 1: Idempotency check by event_id
        if self.repo.is_event_processed(event_id):
            logger.info(
                "Duplicate event skipped: event_id=%s event_type=%s partition=%d offset=%d",
                event_id,
                event_type,
                partition,
                offset,
            )
            return False

        event_ts = parse_event_timestamp(event.get("timestamp"))

        handler_map = {
            "PRODUCT_RECEIVED": self._build_product_received_batch,
            "PRODUCT_SHIPPED": self._build_product_shipped_batch,
            "PRODUCT_MOVED": self._build_product_moved_batch,
            "PRODUCT_RESERVED": self._build_product_reserved_batch,
            "PRODUCT_RELEASED": self._build_product_released_batch,
            "INVENTORY_COUNTED": self._build_inventory_counted_batch,
            "ORDER_CREATED": self._build_order_created_batch,
            "ORDER_COMPLETED": self._build_order_completed_batch,
        }

        handler = handler_map.get(event_type)
        if handler is None:
            raise EventValidationError(
                f"Unsupported event_type: {event_type}", error_code="VALIDATION_ERROR"
            )

        # Step 2: Validate ordering and assemble atomic Cassandra LOGGED BATCH
        batch = self.repo.create_logged_batch()
        applied = handler(event, event_ts, batch)

        if not applied:
            # Event is older than last processed state: ignore state mutation and record event_id
            self.repo.mark_event_processed(
                event_id=event_id,
                event_type=event_type,
                partition=partition,
                offset=offset,
            )
            logger.info(
                "Out-of-order event ignored: event_id=%s event_type=%s timestamp=%s partition=%d offset=%d",
                event_id,
                event_type,
                event_ts.isoformat(),
                partition,
                offset,
            )
            return False

        # Step 3: Atomically commit all table updates and processed_events marker in one logged batch
        self.repo.add_processed_event_to_batch(
            batch=batch,
            event_id=event_id,
            event_type=event_type,
            partition=partition,
            offset=offset,
        )
        self.repo.execute_batch(batch)

        logger.info(
            "Event processed atomically: event_id=%s event_type=%s partition=%d offset=%d",
            event_id,
            event_type,
            partition,
            offset,
        )
        return True

    def _require_fields(self, event: dict, fields: list[str]) -> None:
        for field in fields:
            if event.get(field) is None:
                raise EventValidationError(
                    f"Missing required field '{field}' for {event.get('event_type')}",
                    error_code="VALIDATION_ERROR",
                )

    def _validate_positive_quantity(self, raw_qty: int) -> int:
        qty = int(raw_qty)
        if qty <= 0:
            raise EventValidationError(
                f"Invalid quantity: {qty} (must be positive)",
                error_code="VALIDATION_ERROR",
            )
        return qty

    def _is_out_of_order(self, last_ts: datetime | None, event_ts: datetime) -> bool:
        norm_last = normalize_utc_ms(last_ts)
        return norm_last is not None and event_ts < norm_last

    def _build_product_received_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["product_id", "zone_id", "quantity"])
        product_id = event["product_id"]
        zone_id = event["zone_id"]
        qty = self._validate_positive_quantity(event["quantity"])

        pz = self.repo.get_product_zone(product_id, zone_id)
        if self._is_out_of_order(pz["last_event_timestamp"], event_ts):
            return False

        tot = self.repo.get_product_total(product_id)

        self.repo.add_zone_inventory_to_batch(
            batch=batch,
            product_id=product_id,
            zone_id=zone_id,
            zone_available=pz["available_quantity"] + qty,
            zone_reserved=pz["reserved_quantity"],
            event_ts=event_ts,
        )
        self.repo.add_product_total_to_batch(
            batch=batch,
            product_id=product_id,
            total_available=tot["total_available"] + qty,
            total_reserved=tot["total_reserved"],
            event_ts=latest_timestamp(tot["last_event_timestamp"], event_ts),
        )
        self.repo.add_history_to_batch(
            batch=batch,
            product_id=product_id,
            event_id=event["event_id"],
            event_type=event["event_type"],
            event_ts=event_ts,
            zone_id=zone_id,
            quantity=qty,
        )
        return True

    def _build_product_shipped_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["product_id", "zone_id", "quantity"])
        product_id = event["product_id"]
        zone_id = event["zone_id"]
        qty = self._validate_positive_quantity(event["quantity"])

        pz = self.repo.get_product_zone(product_id, zone_id)
        if self._is_out_of_order(pz["last_event_timestamp"], event_ts):
            return False

        if pz["available_quantity"] < qty:
            raise EventValidationError(
                f"Insufficient available stock for {product_id} in {zone_id}: "
                f"available {pz['available_quantity']}, requested {qty}",
                error_code="INSUFFICIENT_STOCK",
            )

        tot = self.repo.get_product_total(product_id)

        self.repo.add_zone_inventory_to_batch(
            batch=batch,
            product_id=product_id,
            zone_id=zone_id,
            zone_available=pz["available_quantity"] - qty,
            zone_reserved=pz["reserved_quantity"],
            event_ts=event_ts,
        )
        self.repo.add_product_total_to_batch(
            batch=batch,
            product_id=product_id,
            total_available=max(0, tot["total_available"] - qty),
            total_reserved=tot["total_reserved"],
            event_ts=latest_timestamp(tot["last_event_timestamp"], event_ts),
        )
        self.repo.add_history_to_batch(
            batch=batch,
            product_id=product_id,
            event_id=event["event_id"],
            event_type=event["event_type"],
            event_ts=event_ts,
            zone_id=zone_id,
            quantity=qty,
        )
        return True

    def _build_product_moved_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["product_id", "from_zone_id", "to_zone_id", "quantity"])
        product_id = event["product_id"]
        from_zone = event["from_zone_id"]
        to_zone = event["to_zone_id"]
        qty = self._validate_positive_quantity(event["quantity"])

        src = self.repo.get_product_zone(product_id, from_zone)
        dst = self.repo.get_product_zone(product_id, to_zone)

        if self._is_out_of_order(src["last_event_timestamp"], event_ts) or self._is_out_of_order(
            dst["last_event_timestamp"], event_ts
        ):
            return False

        if src["available_quantity"] < qty:
            raise EventValidationError(
                f"Insufficient available stock to move {product_id} from {from_zone}: "
                f"available {src['available_quantity']}, requested {qty}",
                error_code="INSUFFICIENT_STOCK",
            )

        tot = self.repo.get_product_total(product_id)

        # Списывает from source zone and add to destination zone atomically in the same batch
        self.repo.add_zone_inventory_to_batch(
            batch=batch,
            product_id=product_id,
            zone_id=from_zone,
            zone_available=src["available_quantity"] - qty,
            zone_reserved=src["reserved_quantity"],
            event_ts=event_ts,
        )
        self.repo.add_zone_inventory_to_batch(
            batch=batch,
            product_id=product_id,
            zone_id=to_zone,
            zone_available=dst["available_quantity"] + qty,
            zone_reserved=dst["reserved_quantity"],
            event_ts=event_ts,
        )
        self.repo.add_product_total_to_batch(
            batch=batch,
            product_id=product_id,
            total_available=tot["total_available"],
            total_reserved=tot["total_reserved"],
            event_ts=latest_timestamp(tot["last_event_timestamp"], event_ts),
        )
        self.repo.add_history_to_batch(
            batch=batch,
            product_id=product_id,
            event_id=event["event_id"],
            event_type=event["event_type"],
            event_ts=event_ts,
            from_zone_id=from_zone,
            to_zone_id=to_zone,
            quantity=qty,
        )
        return True

    def _build_product_reserved_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["product_id", "zone_id", "quantity"])
        product_id = event["product_id"]
        zone_id = event["zone_id"]
        qty = self._validate_positive_quantity(event["quantity"])

        pz = self.repo.get_product_zone(product_id, zone_id)
        if self._is_out_of_order(pz["last_event_timestamp"], event_ts):
            return False

        if pz["available_quantity"] < qty:
            raise EventValidationError(
                f"Insufficient available stock to reserve {product_id} in {zone_id}: "
                f"available {pz['available_quantity']}, requested {qty}",
                error_code="INSUFFICIENT_STOCK",
            )

        tot = self.repo.get_product_total(product_id)

        self.repo.add_zone_inventory_to_batch(
            batch=batch,
            product_id=product_id,
            zone_id=zone_id,
            zone_available=pz["available_quantity"] - qty,
            zone_reserved=pz["reserved_quantity"] + qty,
            event_ts=event_ts,
        )
        self.repo.add_product_total_to_batch(
            batch=batch,
            product_id=product_id,
            total_available=max(0, tot["total_available"] - qty),
            total_reserved=tot["total_reserved"] + qty,
            event_ts=latest_timestamp(tot["last_event_timestamp"], event_ts),
        )
        self.repo.add_history_to_batch(
            batch=batch,
            product_id=product_id,
            event_id=event["event_id"],
            event_type=event["event_type"],
            event_ts=event_ts,
            zone_id=zone_id,
            quantity=qty,
            order_id=event.get("order_id"),
        )
        return True

    def _build_product_released_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["product_id", "zone_id", "quantity"])
        product_id = event["product_id"]
        zone_id = event["zone_id"]
        qty = self._validate_positive_quantity(event["quantity"])

        pz = self.repo.get_product_zone(product_id, zone_id)
        if self._is_out_of_order(pz["last_event_timestamp"], event_ts):
            return False

        if pz["reserved_quantity"] < qty:
            raise EventValidationError(
                f"Insufficient reserved stock to release {product_id} in {zone_id}: "
                f"reserved {pz['reserved_quantity']}, requested {qty}",
                error_code="INSUFFICIENT_STOCK",
            )

        tot = self.repo.get_product_total(product_id)

        self.repo.add_zone_inventory_to_batch(
            batch=batch,
            product_id=product_id,
            zone_id=zone_id,
            zone_available=pz["available_quantity"] + qty,
            zone_reserved=pz["reserved_quantity"] - qty,
            event_ts=event_ts,
        )
        self.repo.add_product_total_to_batch(
            batch=batch,
            product_id=product_id,
            total_available=tot["total_available"] + qty,
            total_reserved=max(0, tot["total_reserved"] - qty),
            event_ts=latest_timestamp(tot["last_event_timestamp"], event_ts),
        )
        self.repo.add_history_to_batch(
            batch=batch,
            product_id=product_id,
            event_id=event["event_id"],
            event_type=event["event_type"],
            event_ts=event_ts,
            zone_id=zone_id,
            quantity=qty,
        )
        return True

    def _build_inventory_counted_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["product_id", "zone_id"])
        counted = event.get("counted_quantity")
        if counted is None:
            counted = event.get("quantity")
        if counted is None:
            raise EventValidationError(
                "Missing counted_quantity for INVENTORY_COUNTED",
                error_code="VALIDATION_ERROR",
            )

        product_id = event["product_id"]
        zone_id = event["zone_id"]
        counted_qty = int(counted)
        if counted_qty < 0:
            raise EventValidationError(
                f"Invalid counted_quantity: {counted_qty} (cannot be negative)",
                error_code="VALIDATION_ERROR",
            )

        pz = self.repo.get_product_zone(product_id, zone_id)
        if self._is_out_of_order(pz["last_event_timestamp"], event_ts):
            return False

        tot = self.repo.get_product_total(product_id)
        delta = counted_qty - pz["available_quantity"]

        self.repo.add_zone_inventory_to_batch(
            batch=batch,
            product_id=product_id,
            zone_id=zone_id,
            zone_available=counted_qty,
            zone_reserved=pz["reserved_quantity"],
            event_ts=event_ts,
        )
        self.repo.add_product_total_to_batch(
            batch=batch,
            product_id=product_id,
            total_available=max(0, tot["total_available"] + delta),
            total_reserved=tot["total_reserved"],
            event_ts=latest_timestamp(tot["last_event_timestamp"], event_ts),
        )
        self.repo.add_history_to_batch(
            batch=batch,
            product_id=product_id,
            event_id=event["event_id"],
            event_type=event["event_type"],
            event_ts=event_ts,
            zone_id=zone_id,
            quantity=counted_qty,
        )
        return True

    def _resolve_zone_for_item(self, product_id: str, qty: int, explicit_zone: str | None) -> str:
        if explicit_zone:
            return explicit_zone
        zones = self.repo.get_zones_for_product(product_id)
        for zone_row in sorted(zones, key=lambda x: x["zone_id"]):
            if zone_row["available_quantity"] >= qty:
                return zone_row["zone_id"]
        raise EventValidationError(
            f"No zone found with sufficient available stock ({qty}) for product {product_id}",
            error_code="INSUFFICIENT_STOCK",
        )

    def _build_order_created_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["order_id", "items"])
        order_id = event["order_id"]
        items = event["items"] or []
        if not items:
            raise EventValidationError(
                "ORDER_CREATED must contain at least one item",
                error_code="VALIDATION_ERROR",
            )

        existing_order = self.repo.get_order(order_id)
        if existing_order is not None and self._is_out_of_order(
            existing_order["last_event_timestamp"], event_ts
        ):
            return False

        # Stage all mutations in memory so multi-item orders stay consistent in one batch
        zone_states: dict[tuple[str, str], dict] = {}
        product_totals: dict[str, dict] = {}
        resolved_items: list[dict] = []

        for item in items:
            product_id = item["product_id"]
            qty = self._validate_positive_quantity(item["quantity"])
            zone_id = self._resolve_zone_for_item(product_id, qty, item.get("zone_id"))

            key = (product_id, zone_id)
            if key not in zone_states:
                zone_states[key] = dict(self.repo.get_product_zone(product_id, zone_id))
            if product_id not in product_totals:
                product_totals[product_id] = dict(self.repo.get_product_total(product_id))

            pz = zone_states[key]
            if self._is_out_of_order(pz["last_event_timestamp"], event_ts):
                return False

            if pz["available_quantity"] < qty:
                raise EventValidationError(
                    f"Insufficient available stock to reserve {product_id} in {zone_id}: "
                    f"available {pz['available_quantity']}, requested {qty}",
                    error_code="INSUFFICIENT_STOCK",
                )

            pz["available_quantity"] -= qty
            pz["reserved_quantity"] += qty
            pz["last_event_timestamp"] = event_ts

            tot = product_totals[product_id]
            tot["total_available"] = max(0, tot["total_available"] - qty)
            tot["total_reserved"] += qty
            tot["last_event_timestamp"] = latest_timestamp(tot["last_event_timestamp"], event_ts)

            resolved_items.append(
                {"product_id": product_id, "zone_id": zone_id, "quantity": qty}
            )
            self.repo.add_history_to_batch(
                batch=batch,
                product_id=product_id,
                event_id=event["event_id"],
                event_type=event["event_type"],
                event_ts=event_ts,
                zone_id=zone_id,
                quantity=qty,
                order_id=order_id,
            )

        for (product_id, zone_id), pz in zone_states.items():
            self.repo.add_zone_inventory_to_batch(
                batch=batch,
                product_id=product_id,
                zone_id=zone_id,
                zone_available=pz["available_quantity"],
                zone_reserved=pz["reserved_quantity"],
                event_ts=pz["last_event_timestamp"],
            )

        for product_id, tot in product_totals.items():
            self.repo.add_product_total_to_batch(
                batch=batch,
                product_id=product_id,
                total_available=tot["total_available"],
                total_reserved=tot["total_reserved"],
                event_ts=tot["last_event_timestamp"],
            )

        self.repo.add_create_order_to_batch(
            batch=batch,
            order_id=order_id,
            status="CREATED",
            items_json=json.dumps(resolved_items),
            event_ts=event_ts,
        )
        return True

    def _build_order_completed_batch(
        self, event: dict, event_ts: datetime, batch: BatchStatement
    ) -> bool:
        self._require_fields(event, ["order_id"])
        order_id = event["order_id"]
        order = self.repo.get_order(order_id)
        if order is None:
            raise EventValidationError(
                f"Order not found: {order_id}", error_code="ORDER_NOT_FOUND"
            )
        if self._is_out_of_order(order["last_event_timestamp"], event_ts):
            return False
        if order["status"] == "COMPLETED":
            logger.info("Order %s is already COMPLETED", order_id)
            return False

        items = json.loads(order["items_json"])
        zone_states: dict[tuple[str, str], dict] = {}
        product_totals: dict[str, dict] = {}

        for item in items:
            product_id = item["product_id"]
            zone_id = item["zone_id"]
            qty = int(item["quantity"])

            key = (product_id, zone_id)
            if key not in zone_states:
                zone_states[key] = dict(self.repo.get_product_zone(product_id, zone_id))
            if product_id not in product_totals:
                product_totals[product_id] = dict(self.repo.get_product_total(product_id))

            pz = zone_states[key]
            if pz["reserved_quantity"] < qty:
                raise EventValidationError(
                    f"Insufficient reserved stock for order {order_id} ({product_id} in {zone_id}): "
                    f"reserved {pz['reserved_quantity']}, requested {qty}",
                    error_code="INSUFFICIENT_STOCK",
                )

            pz["reserved_quantity"] -= qty
            pz["last_event_timestamp"] = latest_timestamp(pz["last_event_timestamp"], event_ts)

            tot = product_totals[product_id]
            tot["total_reserved"] = max(0, tot["total_reserved"] - qty)
            tot["last_event_timestamp"] = latest_timestamp(tot["last_event_timestamp"], event_ts)

            self.repo.add_history_to_batch(
                batch=batch,
                product_id=product_id,
                event_id=event["event_id"],
                event_type=event["event_type"],
                event_ts=event_ts,
                zone_id=zone_id,
                quantity=qty,
                order_id=order_id,
            )

        for (product_id, zone_id), pz in zone_states.items():
            self.repo.add_zone_inventory_to_batch(
                batch=batch,
                product_id=product_id,
                zone_id=zone_id,
                zone_available=pz["available_quantity"],
                zone_reserved=pz["reserved_quantity"],
                event_ts=pz["last_event_timestamp"],
            )

        for product_id, tot in product_totals.items():
            self.repo.add_product_total_to_batch(
                batch=batch,
                product_id=product_id,
                total_available=tot["total_available"],
                total_reserved=tot["total_reserved"],
                event_ts=tot["last_event_timestamp"],
            )

        self.repo.add_update_order_status_to_batch(
            batch=batch,
            order_id=order_id,
            status="COMPLETED",
            event_ts=event_ts,
        )
        return True
