"""Read bounded PostgreSQL evidence for one Kafka investigation alert."""

import json
import sys
import time
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg.rows import dict_row


def one(cursor, statement, parameters):
    cursor.execute(statement, parameters)
    return cursor.fetchone()


def many(cursor, statement, parameters):
    cursor.execute(statement, parameters)
    return cursor.fetchall()


def load_evidence(alert):
    customer_id = alert["customer_id"]
    item_id = alert["item_id"]
    account_id = alert["account_id"]
    transaction_id = alert["transaction_id"]
    event_id = alert["event_id"]
    source = alert["source"]
    observed_at = datetime.fromisoformat(
        alert["observed_at"].replace("Z", "+00:00")
    )

    with psycopg.connect(
        connect_timeout=5,
        options="-c statement_timeout=5000",
        row_factory=dict_row,
    ) as connection:
        connection.read_only = True

        with connection.cursor() as cursor:
            access = one(
                cursor,
                """
                SELECT current_user AS role_name,
                       current_setting('transaction_read_only')
                           AS read_only,
                       has_table_privilege(
                           current_user,
                           'fraudguard.fact_account_context',
                           'INSERT'
                       ) AS can_insert
                """,
                (),
            )
            if (
                access["role_name"] != "fraudguard_investigator"
                or access["read_only"] != "on"
                or access["can_insert"]
            ):
                raise RuntimeError(
                    "Investigation database access is not read-only"
                )

            # The warehouse is an independent Kafka consumer. Give it
            # a short period to store this event before investigating.
            for _ in range(10):
                event = one(
                    cursor,
                    """
                    SELECT event_id, observed_at, transaction_date,
                           amount, pending, change_type, merchant_name
                    FROM fraudguard.fact_transaction_event
                    WHERE source = %s AND event_id = %s
                      AND customer_id = %s AND item_id = %s
                      AND account_id = %s AND transaction_id = %s
                    ORDER BY observed_at DESC
                    LIMIT 1
                    """,
                    (
                        source, event_id, customer_id, item_id,
                        account_id, transaction_id,
                    ),
                )
                context = one(
                    cursor,
                    """
                    SELECT observed_at, amount, prior_count, prior_mean,
                           prior_7d_count,
                           prior_matching_90d_count,
                           prior_matching_90d_mean,
                           days_since_previous_match
                    FROM fraudguard.fact_account_context
                    WHERE customer_id = %s AND item_id = %s
                      AND account_id = %s AND transaction_id = %s
                      AND payload->>'source' = %s
                      AND payload->>'event_id' = %s
                    LIMIT 1
                    """,
                    (
                        customer_id, item_id, account_id,
                        transaction_id, source, event_id,
                    ),
                )
                if event is not None and context is not None:
                    break
                time.sleep(2)
            else:
                raise RuntimeError(
                    f"Warehouse has not stored event and context "
                    f"for {event_id}"
                )

            customer = one(
                cursor,
                """
                SELECT customer_id, source, attributes
                FROM fraudguard.dim_customer
                WHERE customer_id = %s AND source = %s
                """,
                (customer_id, source),
            )
            item = one(
                cursor,
                """
                SELECT customer_id, item_id, institution_name,
                       source, attributes
                FROM fraudguard.dim_item
                WHERE customer_id = %s AND item_id = %s
                  AND source = %s
                """,
                (customer_id, item_id, source),
            )
            account = one(
                cursor,
                """
                SELECT customer_id, item_id, account_id,
                       account_type, iso_currency_code,
                       source, attributes
                FROM fraudguard.dim_account
                WHERE customer_id = %s AND item_id = %s
                  AND account_id = %s AND source = %s
                """,
                (customer_id, item_id, account_id, source),
            )
            if not all((customer, item, account)):
                raise RuntimeError(
                    f"Missing customer, item, or account for {event_id}"
                )

            other_accounts = many(
                cursor,
                """
                SELECT item_id, account_id, account_type,
                       iso_currency_code
                FROM fraudguard.dim_account
                WHERE customer_id = %s AND source = %s
                ORDER BY item_id, account_id
                LIMIT 12
                """,
                (customer_id, source),
            )
            prior_events = many(
                cursor,
                """
                SELECT event_id, observed_at, transaction_date,
                       transaction_id, amount, merchant_name
                FROM fraudguard.fact_transaction_event
                WHERE customer_id = %s AND item_id = %s
                  AND account_id = %s AND source = %s
                  AND observed_at < %s
                  AND event_id IS DISTINCT FROM %s
                  AND pending IS FALSE
                  AND amount > 0
                  AND change_type IN ('added', 'modified')
                ORDER BY observed_at DESC,
                         kafka_partition DESC, kafka_offset DESC
                LIMIT 12
                """,
                (
                    customer_id, item_id, account_id, source,
                    observed_at, event_id,
                ),
            )

    evidence = {
        "source": "postgresql_warehouse",
        "alert_observed_at": alert["observed_at"],
        "customer": customer,
        "item": item,
        "account": account,
        "customer_accounts": other_accounts,
        "matched_transaction_event": event,
        "matched_account_context": context,
        "recent_prior_account_events": prior_events,
        "interpretation_limits": (
            "Recent events are ledger events, not necessarily distinct "
            "purchases. They were observed before this alert. "
            "Dimension profiles are read at investigation time and "
            "may have changed since the alert."
        ),
    }
    return json.loads(
        json.dumps(evidence, default=str, allow_nan=False)
    )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(
            "Usage: python investigation_evidence_v1.py ALERT_JSON"
        )

    alert = json.loads(Path(sys.argv[1]).read_text())
    evidence = load_evidence(alert)

    print("Read-only PostgreSQL evidence verified.")
    print("Customer:", evidence["customer"]["customer_id"])
    print("Account:", evidence["account"]["account_id"])
    print(
        "Matched event:",
        evidence["matched_transaction_event"]["event_id"],
    )
    print(
        "Prior count:",
        evidence["matched_account_context"]["prior_count"],
    )
    print(
        "Recent prior ledger events:",
        len(evidence["recent_prior_account_events"]),
    )
    print(
        "Customer accounts returned:",
        len(evidence["customer_accounts"]),
    )
    print(
        "Customer profile fields:",
        sorted(evidence["customer"]["attributes"]),
    )
