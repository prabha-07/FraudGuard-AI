SET 'pipeline.name' = 'fraudguard-normalize-synthetic-live-v1';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '30 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints';

CREATE TABLE synthetic_raw (
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.synthetic.full.v1',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-normalize-synthetic-live-v1',
    'scan.startup.mode' = 'specific-offsets',
    'scan.startup.specific-offsets' = 'partition:0,offset:76923;partition:1,offset:76452;partition:2,offset:76916',
    'format' = 'raw'
);

CREATE TABLE normalized_full (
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
    category_confidence STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.normalized.full.v3',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'key.fields' = 'customer_id;item_id;transaction_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO normalized_full
SELECT
    3,
    JSON_VALUE(payload, '$.source'),
    JSON_VALUE(payload, '$.event_id'),
    JSON_VALUE(payload, '$.observed_at'),
    JSON_VALUE(payload, '$.customer_id'),
    JSON_VALUE(payload, '$.item_id'),
    JSON_VALUE(payload, '$.change_type'),
    JSON_VALUE(payload, '$.transaction.transaction_id'),
    JSON_VALUE(payload, '$.transaction.account_id'),
    JSON_VALUE(payload, '$.transaction.authorized_date'),
    JSON_VALUE(payload, '$.transaction.date'),
    TRY_CAST(JSON_VALUE(payload, '$.transaction.amount') AS DOUBLE),
    TRY_CAST(JSON_VALUE(payload, '$.transaction.pending') AS BOOLEAN),
    JSON_VALUE(payload, '$.transaction.pending_transaction_id'),
    JSON_VALUE(payload, '$.transaction.name'),
    JSON_VALUE(payload, '$.transaction.merchant_name'),
    JSON_VALUE(payload, '$.transaction.payment_channel'),
    JSON_VALUE(payload, '$.transaction.iso_currency_code'),
    JSON_VALUE(payload, '$.transaction.personal_finance_category.primary'),
    JSON_VALUE(payload, '$.transaction.personal_finance_category.detailed'),
    JSON_VALUE(payload, '$.transaction.personal_finance_category.confidence_level')
FROM synthetic_raw
WHERE JSON_VALUE(payload, '$.customer_id') IS NOT NULL
  AND JSON_VALUE(payload, '$.item_id') IS NOT NULL
  AND JSON_VALUE(payload, '$.transaction.transaction_id') IS NOT NULL;
