ALTER TABLE bronze.raw_listings
ADD COLUMN IF NOT EXISTS kafka_topic TEXT;

ALTER TABLE bronze.raw_listings
ADD COLUMN IF NOT EXISTS kafka_partition INTEGER;

ALTER TABLE bronze.raw_listings
ADD COLUMN IF NOT EXISTS kafka_offset BIGINT;

ALTER TABLE bronze.raw_listings
ADD COLUMN IF NOT EXISTS record_hash TEXT;

ALTER TABLE bronze.raw_listings
ADD COLUMN IF NOT EXISTS bronze_loaded_at TIMESTAMPTZ DEFAULT now();

UPDATE bronze.raw_listings
SET record_hash = md5(raw_json::text)
WHERE record_hash IS NULL;

UPDATE bronze.raw_listings
SET bronze_loaded_at = now()
WHERE bronze_loaded_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_bronze_raw_listings_ingestion
ON bronze.raw_listings (ingestion_timestamp);

CREATE INDEX IF NOT EXISTS idx_bronze_raw_listings_record_hash
ON bronze.raw_listings (record_hash);

CREATE INDEX IF NOT EXISTS idx_bronze_raw_listings_kafka_offset
ON bronze.raw_listings (kafka_topic, kafka_partition, kafka_offset);
