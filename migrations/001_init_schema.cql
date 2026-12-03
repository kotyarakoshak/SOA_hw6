-- Keyspace for the warehouse management system
CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

-- 1. Product inventory per zone
-- Query pattern: SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;
-- Partition key: product_id, Clustering key: zone_id
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    last_event_timestamp timestamp,
    updated_at timestamp,
    PRIMARY KEY ((product_id), zone_id)
);

-- 2. Aggregated product inventory across all warehouse zones
-- Query pattern: SELECT * FROM inventory_by_product WHERE product_id = ?;
-- Partition key: product_id for O(1) lookup without scanning zones
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY,
    total_available int,
    total_reserved int,
    last_event_timestamp timestamp,
    updated_at timestamp
);

-- 3. All products stored in a specific zone
-- Query pattern: SELECT * FROM inventory_by_zone WHERE zone_id = ?;
-- Partition key: zone_id, Clustering key: product_id
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    last_event_timestamp timestamp,
    updated_at timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

-- 4. Orders table storing status and reserved items with zone assignments
CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text PRIMARY KEY,
    status text,
    items_json text,
    last_event_timestamp timestamp,
    created_at timestamp,
    updated_at timestamp
);

-- 5. Processed events table for idempotent deduplication
CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text PRIMARY KEY,
    event_type text,
    kafka_partition int,
    kafka_offset bigint,
    processed_at timestamp
);

-- 6. Audit log of inventory events per product
CREATE TABLE IF NOT EXISTS warehouse.event_history (
    product_id text,
    event_time timestamp,
    event_id text,
    event_type text,
    zone_id text,
    from_zone_id text,
    to_zone_id text,
    quantity int,
    order_id text,
    PRIMARY KEY ((product_id), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC);
