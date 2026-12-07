SET 'pipeline.name' = 'fraudguard-account-features-v1';

SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';

SET 'execution.checkpointing.interval' = '30 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints';

CREATE TABLE current_transactions (
    customer_id STRING,
    item_id STRING,
    transaction_id STRING,
    change_type STRING,
    account_id STRING,
    is_posted_outflow BOOLEAN,
    posted_outflow_amount DOUBLE,
    PRIMARY KEY (customer_id, item_id, transaction_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'txn.features.v2',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json',
    'value.fields-include' = 'ALL'
);

CREATE TABLE account_features (
    customer_id STRING,
    item_id STRING,
    account_id STRING,
    current_transaction_count BIGINT,
    posted_outflow_count BIGINT,
    posted_outflow_total DOUBLE,
    posted_outflow_mean DOUBLE,
    PRIMARY KEY (customer_id, item_id, account_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'acct.features.v1',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO account_features
SELECT
    customer_id,
    item_id,
    account_id,
    COUNT(*),
    SUM(
        CASE
            WHEN is_posted_outflow = TRUE
                 AND posted_outflow_amount > 0
            THEN CAST(1 AS BIGINT)
            ELSE CAST(0 AS BIGINT)
        END
    ),
    SUM(
        CASE
            WHEN is_posted_outflow = TRUE
                 AND posted_outflow_amount > 0
            THEN posted_outflow_amount
            ELSE CAST(0 AS DOUBLE)
        END
    ),
    AVG(
        CASE
            WHEN is_posted_outflow = TRUE
                 AND posted_outflow_amount > 0
            THEN posted_outflow_amount
            ELSE CAST(NULL AS DOUBLE)
        END
    )
FROM current_transactions
WHERE account_id IS NOT NULL
  AND change_type <> 'removed'
GROUP BY customer_id, item_id, account_id;
