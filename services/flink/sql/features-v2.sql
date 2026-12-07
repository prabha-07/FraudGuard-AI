SET 'pipeline.name' = 'fraudguard-transaction-features-v2';

SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';

SET 'execution.checkpointing.interval' = '30 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints';

CREATE TABLE normalized_input (
    customer_id STRING,
    item_id STRING,
    change_type STRING,
    transaction_id STRING,
    account_id STRING,
    transaction_date STRING,
    amount DOUBLE,
    pending BOOLEAN,
    transaction_name STRING,
    merchant_name STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.normalized',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-transaction-features-v2',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE transaction_features_v2 (
    customer_id STRING,
    item_id STRING,
    transaction_id STRING,
    change_type STRING,
    account_id STRING,
    transaction_date STRING,
    amount DOUBLE,
    pending BOOLEAN,
    merchant_name STRING,
    is_active BOOLEAN,
    is_outflow BOOLEAN,
    is_large_outflow BOOLEAN,
    is_posted_outflow BOOLEAN,
    posted_outflow_amount DOUBLE,
    log_abs_amount DOUBLE,
    transaction_weekday BIGINT,
    merchant_present BOOLEAN,
    schema_version INT
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.features.v2',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'key.fields' = 'customer_id;item_id;transaction_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO transaction_features_v2
SELECT
    customer_id,
    item_id,
    transaction_id,
    change_type,
    account_id,
    transaction_date,
    amount,
    pending,
    merchant_name,

    CASE WHEN change_type = 'removed' THEN FALSE ELSE TRUE END,
    CASE WHEN change_type = 'removed' THEN FALSE ELSE amount > 0 END,
    CASE WHEN change_type = 'removed' THEN FALSE ELSE amount >= 500 END,

    CASE
        WHEN change_type <> 'removed'
             AND pending = FALSE
             AND amount > 0
        THEN TRUE
        ELSE FALSE
    END,

    CASE
        WHEN change_type <> 'removed'
             AND pending = FALSE
             AND amount > 0
        THEN amount
        ELSE CAST(NULL AS DOUBLE)
    END,

    CASE
        WHEN change_type <> 'removed' AND amount IS NOT NULL
        THEN LN(1.0 + ABS(amount))
        ELSE CAST(NULL AS DOUBLE)
    END,

    CASE
        WHEN change_type <> 'removed'
        THEN EXTRACT(DOW FROM TRY_CAST(transaction_date AS DATE))
        ELSE CAST(NULL AS BIGINT)
    END,

    CASE
        WHEN change_type <> 'removed'
             AND merchant_name IS NOT NULL
             AND TRIM(merchant_name) <> ''
        THEN TRUE
        ELSE FALSE
    END,

    2
FROM normalized_input
WHERE customer_id IS NOT NULL
  AND item_id IS NOT NULL
  AND transaction_id IS NOT NULL;
