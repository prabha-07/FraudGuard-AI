SET 'pipeline.name' = 'fraudguard-synthetic-live-features-v1';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '30 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints';

CREATE TABLE normalized_full (
    source STRING,
    event_id STRING,
    observed_at STRING,
    customer_id STRING,
    item_id STRING,
    change_type STRING,
    transaction_id STRING,
    account_id STRING,
    authorized_date STRING,
    transaction_date STRING,
    amount DOUBLE,
    pending BOOLEAN,
    pending_transaction_id STRING,
    transaction_name STRING,
    merchant_name STRING,
    payment_channel STRING,
    iso_currency_code STRING,
    category_primary STRING,
    category_detailed STRING,
    category_confidence STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.normalized.full.v3',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-synthetic-live-features-v1',
    'scan.startup.mode' = 'specific-offsets',
    'scan.startup.specific-offsets' = 'partition:0,offset:76923;partition:1,offset:76452;partition:2,offset:76916',
    'format' = 'json'
);

CREATE TABLE transaction_features (
    schema_version INT,
    source STRING,
    event_id STRING,
    observed_at STRING,
    customer_id STRING,
    item_id STRING,
    change_type STRING,
    transaction_id STRING,
    account_id STRING,
    authorized_date STRING,
    transaction_date STRING,
    amount DOUBLE,
    pending BOOLEAN,
    pending_transaction_id STRING,
    transaction_name STRING,
    merchant_name STRING,
    payment_channel STRING,
    iso_currency_code STRING,
    category_primary STRING,
    category_detailed STRING,
    category_confidence STRING,
    is_active BOOLEAN,
    is_outflow BOOLEAN,
    is_large_outflow BOOLEAN,
    is_posted_outflow BOOLEAN,
    posted_outflow_amount DOUBLE,
    log_abs_amount DOUBLE,
    transaction_weekday BIGINT,
    merchant_present BOOLEAN
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.features.full.v3',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'key.fields' = 'customer_id;item_id;transaction_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TEMPORARY VIEW classified_events AS
SELECT
    *,
    COALESCE(change_type IN ('added', 'modified'), FALSE) AS is_active,
    COALESCE(
        change_type IN ('added', 'modified') AND pending = FALSE AND amount > 0,
        FALSE
    ) AS is_posted_outflow
FROM normalized_full;

INSERT INTO transaction_features
SELECT
    3 AS schema_version,
    source,
    event_id,
    observed_at,
    customer_id,
    item_id,
    change_type,
    transaction_id,
    account_id,
    authorized_date,
    transaction_date,
    amount,
    pending,
    pending_transaction_id,
    transaction_name,
    merchant_name,
    payment_channel,
    iso_currency_code,
    category_primary,
    category_detailed,
    category_confidence,
    is_active,
    COALESCE(is_active AND amount > 0, FALSE) AS is_outflow,
    COALESCE(is_active AND amount >= 500, FALSE) AS is_large_outflow,
    is_posted_outflow,
    CASE WHEN is_posted_outflow THEN amount END AS posted_outflow_amount,
    CASE WHEN is_active THEN LN(1.0 + ABS(amount)) END AS log_abs_amount,
    CASE WHEN is_active
         THEN EXTRACT(DOW FROM TRY_CAST(transaction_date AS DATE))
    END AS transaction_weekday,
    COALESCE(is_active AND TRIM(merchant_name) <> '', FALSE) AS merchant_present
FROM classified_events;
