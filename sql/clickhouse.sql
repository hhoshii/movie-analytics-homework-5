CREATE TABLE IF NOT EXISTS movie_events
(
    event_id UUID,
    user_id String,
    movie_id String,
    event_type LowCardinality(String),
    timestamp DateTime64(3, 'UTC'),
    device_type LowCardinality(String),
    session_id String,
    progress_seconds Int32
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (toDate(timestamp), user_id, event_id);

CREATE TABLE IF NOT EXISTS movie_events_kafka
(
    event_id UUID,
    user_id String,
    movie_id String,
    event_type Enum8('VIEW_STARTED' = 1, 'VIEW_FINISHED' = 2, 'VIEW_PAUSED' = 3,
        'VIEW_RESUMED' = 4, 'LIKED' = 5, 'SEARCHED' = 6),
    timestamp DateTime64(3, 'UTC'),
    device_type Enum8('MOBILE' = 1, 'DESKTOP' = 2, 'TV' = 3, 'TABLET' = 4),
    session_id String,
    progress_seconds Int32
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka1:9092,kafka2:9092,kafka3:9092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'movie-events-clickhouse',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://schema-registry:8081';

CREATE MATERIALIZED VIEW IF NOT EXISTS ingest_movie_events TO movie_events AS
SELECT event_id, user_id, movie_id, toString(event_type) AS event_type,
    timestamp, toString(device_type) AS device_type, session_id, progress_seconds
FROM movie_events_kafka;

CREATE TABLE IF NOT EXISTS daily_metrics
(
    day Date,
    metric LowCardinality(String),
    dimension String,
    value Nullable(Float64),
    computed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
PARTITION BY day
ORDER BY (day, metric, dimension);

CREATE TABLE IF NOT EXISTS daily_metrics_stage AS daily_metrics;
