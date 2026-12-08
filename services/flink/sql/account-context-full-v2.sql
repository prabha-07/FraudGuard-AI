SET 'pipeline.name' = 'fraudguard-account-context-full-v2';
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '3';

CREATE TABLE feature_events (
    source STRING,
    customer_id STRING,
    item_id STRING,
    account_id STRING,
    transaction_id STRING,
    event_id STRING,
    observed_at STRING,
    transaction_date STRING,
    iso_currency_code STRING,
    amount DOUBLE,
    transaction_name STRING,
    merchant_name STRING,
    category_primary STRING,
    log_abs_amount DOUBLE,
    transaction_weekday BIGINT,
    is_posted_outflow BOOLEAN,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.features.full.v3',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-account-context-full-v2',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'format' = 'json'
);

CREATE TABLE account_context (
    schema_version INT,
    source STRING,
    customer_id STRING,
    item_id STRING,
    account_id STRING,
    transaction_id STRING,
    event_id STRING,
    observed_at STRING,
    transaction_date STRING,
    iso_currency_code STRING,
    amount DOUBLE,
    transaction_name STRING,
    merchant_name STRING,
    category_primary STRING,
    log_abs_amount DOUBLE,
    transaction_weekday BIGINT,
    prior_count BIGINT,
    prior_mean DOUBLE,
    prior_7d_count BIGINT,
    merchant_is_new BOOLEAN,
    merchant_unknown BOOLEAN,
    prior_matching_90d_count BIGINT,
    prior_matching_90d_mean DOUBLE,
    days_since_previous_match INT
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.account-context.full.v2',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'key.fields' = 'source;customer_id;item_id;transaction_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TEMPORARY VIEW parsed_events AS
SELECT
    *,
    TRY_CAST(
        REPLACE(REPLACE(observed_at, 'T', ' '), '+00:00', '')
        AS TIMESTAMP(6)
    ) AS observed_ts
FROM feature_events
WHERE observed_at LIKE '%+00:00';

CREATE TEMPORARY VIEW dedup_events AS
SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY source, customer_id, item_id, transaction_id, event_id
            ORDER BY kafka_partition, kafka_offset
        ) AS event_copy
    FROM parsed_events
    WHERE observed_ts IS NOT NULL
      AND event_id IS NOT NULL
) AS event_copies
WHERE event_copy = 1;

CREATE TEMPORARY VIEW transaction_versions AS
SELECT
    *,
    LEAD(observed_ts) OVER (
        PARTITION BY source, customer_id, item_id, transaction_id
        ORDER BY observed_ts, kafka_partition, kafka_offset
    ) AS next_observed_ts,
    MIN(CASE WHEN is_posted_outflow THEN observed_ts END) OVER (
        PARTITION BY source, customer_id, item_id, transaction_id
    ) AS first_posted_ts,
    LOWER(NULLIF(TRIM(merchant_name), '')) AS merchant_key,
    LOWER(NULLIF(TRIM(transaction_name), '')) AS description_key
FROM dedup_events;

CREATE TEMPORARY VIEW first_posted_purchases AS
SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY source, customer_id, item_id, transaction_id
            ORDER BY observed_ts, kafka_partition, kafka_offset
        ) AS posting_number
    FROM transaction_versions
    WHERE is_posted_outflow = TRUE
      AND account_id IS NOT NULL
      AND iso_currency_code IS NOT NULL
) AS postings
WHERE posting_number = 1;

CREATE TEMPORARY VIEW purchase_history AS
SELECT
    c.*,
    h.transaction_id AS prior_transaction_id,
    h.amount AS prior_amount,
    h.merchant_key AS prior_merchant_key,
    h.category_primary AS prior_category_primary,
    h.description_key AS prior_description_key,
    h.first_posted_ts AS prior_posted_ts
FROM first_posted_purchases c
LEFT JOIN transaction_versions h
  ON h.source = c.source
 AND h.customer_id = c.customer_id
 AND h.item_id = c.item_id
 AND h.account_id = c.account_id
 AND h.iso_currency_code = c.iso_currency_code
 AND h.transaction_id <> c.transaction_id
 AND h.is_posted_outflow = TRUE
 AND h.observed_ts < c.observed_ts
 AND (h.next_observed_ts IS NULL OR h.next_observed_ts >= c.observed_ts);

INSERT INTO account_context
SELECT
    2 AS schema_version,
    c.source,
    c.customer_id,
    c.item_id,
    c.account_id,
    c.transaction_id,
    c.event_id,
    c.observed_at,
    c.transaction_date,
    c.iso_currency_code,
    c.amount,
    c.transaction_name,
    c.merchant_name,
    c.category_primary,
    c.log_abs_amount,
    c.transaction_weekday,

    COUNT(c.prior_transaction_id) AS prior_count,
    AVG(c.prior_amount) AS prior_mean,

    SUM(
        CASE WHEN c.prior_posted_ts >= c.observed_ts - INTERVAL '7' DAY
             THEN CAST(1 AS BIGINT)
             ELSE CAST(0 AS BIGINT)
        END
    ) AS prior_7d_count,

    CASE
        WHEN c.merchant_key IS NULL THEN CAST(NULL AS BOOLEAN)
        ELSE MAX(
            CASE WHEN c.prior_merchant_key = c.merchant_key
                 THEN 1 ELSE 0 END
        ) = 0
    END AS merchant_is_new,

    c.merchant_key IS NULL AS merchant_unknown,

    SUM(
        CASE
            WHEN c.description_key IS NOT NULL
             AND c.category_primary IS NOT NULL
             AND c.prior_description_key = c.description_key
             AND c.prior_category_primary = c.category_primary
             AND c.prior_posted_ts >= c.observed_ts - INTERVAL '90' DAY
            THEN CAST(1 AS BIGINT)
            ELSE CAST(0 AS BIGINT)
        END
    ) AS prior_matching_90d_count,

    AVG(
        CASE
            WHEN c.description_key IS NOT NULL
             AND c.category_primary IS NOT NULL
             AND c.prior_description_key = c.description_key
             AND c.prior_category_primary = c.category_primary
             AND c.prior_posted_ts >= c.observed_ts - INTERVAL '90' DAY
            THEN c.prior_amount
            ELSE CAST(NULL AS DOUBLE)
        END
    ) AS prior_matching_90d_mean,

    TIMESTAMPDIFF(
        DAY,
        MAX(
            CASE
                WHEN c.description_key IS NOT NULL
                 AND c.category_primary IS NOT NULL
                 AND c.prior_description_key = c.description_key
                 AND c.prior_category_primary = c.category_primary
                 AND c.prior_posted_ts >= c.observed_ts - INTERVAL '90' DAY
                THEN c.prior_posted_ts
                ELSE CAST(NULL AS TIMESTAMP(6))
            END
        ),
        c.observed_ts
    ) AS days_since_previous_match

FROM purchase_history c
GROUP BY
    c.source, c.customer_id, c.item_id, c.account_id, c.transaction_id,
    c.event_id, c.observed_at, c.observed_ts, c.transaction_date,
    c.iso_currency_code, c.amount, c.transaction_name, c.merchant_name,
    c.merchant_key, c.description_key, c.category_primary,
    c.log_abs_amount, c.transaction_weekday;
