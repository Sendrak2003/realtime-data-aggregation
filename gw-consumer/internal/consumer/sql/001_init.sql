-- Cold Path: сырые данные
CREATE TABLE IF NOT EXISTS page_views_raw (
    event_date Date DEFAULT today(),
    event_time DateTime64(3, 'UTC'),
    page_id String,
    user_id String,
    duration_ms UInt32,
    user_agent String,
    ip_address String,
    region LowCardinality(String),
    is_bounce UInt8,
    kafka_offset Int64,
    kafka_partition Int32,
    processed_time DateTime DEFAULT now()
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, page_id, user_id)
TTL event_date + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- Hot Path: минутные агрегаты
CREATE TABLE IF NOT EXISTS page_views_agg_minute (
    window_start DateTime,
    page_id String,
    view_count AggregateFunction(sum, UInt64),
    total_duration AggregateFunction(sum, UInt64),
    unique_users AggregateFunction(uniq, String),
    bounce_count AggregateFunction(sum, UInt8)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, page_id)
TTL window_start + INTERVAL 7 DAY;

-- Часовые агрегаты
CREATE TABLE IF NOT EXISTS page_views_agg_hour (
    window_start DateTime,
    page_id String,
    view_count AggregateFunction(sum, UInt64),
    total_duration AggregateFunction(sum, UInt64),
    unique_users AggregateFunction(uniq, String),
    bounce_count AggregateFunction(sum, UInt8)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, page_id);

-- DLQ
CREATE TABLE IF NOT EXISTS processing_errors (
    error_time DateTime,
    raw_message String,
    error_reason String,
    kafka_offset Int64,
    kafka_partition Int32
) ENGINE = MergeTree()
ORDER BY (error_time);

-- MV: сырые → минутные агрегаты
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_page_views_minute
TO page_views_agg_minute AS
SELECT
    toStartOfMinute(event_time) AS window_start,
    page_id,
    sumState(toUInt64(1))           AS view_count,
    sumState(toUInt64(duration_ms)) AS total_duration,
    uniqState(user_id)              AS unique_users,
    sumState(is_bounce)             AS bounce_count
FROM page_views_raw
GROUP BY window_start, page_id;

-- MV: сырые → часовые агрегаты
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_page_views_hour
TO page_views_agg_hour AS
SELECT
    toStartOfHour(event_time) AS window_start,
    page_id,
    sumState(toUInt64(1))           AS view_count,
    sumState(toUInt64(duration_ms)) AS total_duration,
    uniqState(user_id)              AS unique_users,
    sumState(is_bounce)             AS bounce_count
FROM page_views_raw
GROUP BY window_start, page_id;
