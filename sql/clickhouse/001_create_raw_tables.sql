-- Urban Mobility Data Platform
-- M1.2: ClickHouse raw ingestion tables

CREATE DATABASE IF NOT EXISTS mobility;

-- Raw table: preserves the original NYC TLC data
-- plus deterministic source identifiers.

CREATE TABLE IF NOT EXISTS mobility.yellow_taxi_raw
(
    VendorID Int32,
    tpep_pickup_datetime DateTime64(6, 'UTC'),
    tpep_dropoff_datetime DateTime64(6, 'UTC'),
    passenger_count Nullable(Int64),
    trip_distance Float64,
    RatecodeID Nullable(Int64),
    store_and_fwd_flag LowCardinality(Nullable(String)),
    PULocationID Int32,
    DOLocationID Int32,
    payment_type Int64,
    fare_amount Float64,
    extra Float64,
    mta_tax Float64,
    tip_amount Float64,
    tolls_amount Float64,
    improvement_surcharge Float64,
    total_amount Float64,
    congestion_surcharge Nullable(Float64),
    Airport_fee Nullable(Float64),

    -- Ingestion metadata
    source_file_id String,
    source_row_number UInt64,
    trip_row_id String
)
ENGINE = MergeTree()
ORDER BY (source_file_id, source_row_number);

-- Staging table: same schema as the raw table.
-- Data is validated here before publication.

CREATE TABLE IF NOT EXISTS mobility.yellow_taxi_raw_staging
AS mobility.yellow_taxi_raw;
