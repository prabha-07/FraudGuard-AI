import argparse
import json
import math
import os
import random
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path


# Fictional merchants. Amount ranges are illustrative USD purchase sizes.
CATALOG = {
    "groceries": (
        (12, 140),
        "FOOD_AND_DRINK",
        "Willow Market|Harbor Grocers|Northside Foods|Fresh Basket|"
        "Oak Valley Market|Cedar Foods|Town Square Grocery|Greenfield Produce",
    ),
    "restaurants": (
        (8, 85),
        "FOOD_AND_DRINK",
        "Maple Diner|Riverbend Kitchen|Bluebird Cafe|Union Pizza|"
        "Sunrise Bagels|Copper Noodle|Parkside Grill|Juniper Coffee",
    ),
    "transport": (
        (3, 65),
        "TRANSPORTATION",
        "Metro Transit|City Rail|Harbor Parking|Northside Taxi|"
        "Central Rides|Parkway Toll",
    ),
    "fuel": (
        (25, 100),
        "TRANSPORTATION",
        "Pioneer Fuel|Lakeview Gas|Summit Fuel|Evergreen Service|"
        "Westgate Fuel|Union Station Gas",
    ),
    "shopping": (
        (12, 230),
        "GENERAL_MERCHANDISE",
        "Market Street Goods|Brightline Outfitters|Corner Electronics|"
        "Westfield Books|Orchard Apparel|Cedar Home|Northstar Sports|"
        "Canvas Supply",
    ),
    "health": (
        (8, 180),
        "MEDICAL",
        "Community Pharmacy|Lakeview Clinic|Wellness Dental|"
        "Harbor Optical|Summit Health|Neighborhood Pharmacy",
    ),
    "entertainment": (
        (10, 130),
        "ENTERTAINMENT",
        "Bright Cinema|City Museum|Riverfront Tickets|Arcade Hall|"
        "North Stage|Crescent Music",
    ),
    "online_services": (
        (5, 75),
        "GENERAL_MERCHANDISE",
        "Cloudline Storage|Streambox Media|Pagewise Digital|"
        "Soundlane Music|Gameport Online|Focus Software",
    ),
    "travel": (
        (85, 750),
        "TRAVEL",
        "Summit Airlines|Harbor Hotels|Northline Travel|Lakeside Inn|"
        "Atlas Rail|Waypoint Lodging",
    ),
    "home_services": (
        (25, 320),
        "HOME_IMPROVEMENT",
        "Clearwater Repairs|Cedar Hardware|Homefield Supply|"
        "Parkside Plumbing|Bright Electric|Greenway Garden",
    ),
}

CATEGORIES = tuple(CATALOG)
CATEGORY_WEIGHTS = (19, 20, 12, 10, 15, 5, 5, 7, 2, 5)


def business_days(day, count):
    """Advance by a number of weekdays."""
    while count:
        day += timedelta(days=1)
        if day.weekday() < 5:
            count -= 1
    return day


def timestamp(day, hour=12, second=0):
    value = datetime.combine(
        day,
        time(hour, 0, second),
        timezone.utc,
    )
    return value.isoformat()


def write_jsonl(path, rows):
    with path.open("w", encoding="utf-8") as output:
        for row in rows:
            output.write(
                json.dumps(row, separators=(",", ":")) + "\n"
            )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--customers", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=20261207)
    parser.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=date(2026, 6, 1),
    )
    args = parser.parse_args()

    if args.customers < 1:
        parser.error("--customers must be positive")

    os.umask(0o077)

    if args.output.exists() and any(args.output.iterdir()):
        raise SystemExit(
            "Output directory is not empty. Choose a new "
            "versioned directory to preserve the previous dataset."
        )

    args.output.mkdir(parents=True, exist_ok=True, mode=0o700)
    rng = random.Random(args.seed)

    customers = []
    items = []
    accounts = []
    events = []
    labels = []
    totals = Counter()

    def record(
        customer_id,
        item_id,
        account_id,
        event_id,
        transaction,
        category,
        scenario,
        observed_day,
        emit_pending=False,
        modified=False,
        removed=False,
        related=None,
    ):
        """Add one logical transaction and its change events."""
        base = {
            "schema_version": 1,
            "source": "synthetic",
            "customer_id": customer_id,
            "item_id": item_id,
        }
        transaction = dict(transaction)

        if category is not None:
            primary = (
                CATALOG[category][1]
                if category in CATALOG
                else category
            )
            transaction["personal_finance_category"] = {
                "primary": primary,
                "detailed": None,
                "confidence_level": "LOW",
                "version": "v2",
            }

        def add(event_key, day, change_type, value, hour=12, second=0):
            events.append({
                **base,
                "event_id": event_key,
                "observed_at": timestamp(day, hour, second),
                "change_type": change_type,
                "transaction": value,
            })
            totals[change_type] += 1

        if emit_pending:
            pending_transaction = dict(
                transaction,
                date=transaction["authorized_date"],
                pending=True,
            )
            add(
                event_id + ":pending",
                observed_day,
                "added",
                pending_transaction,
                hour=10,
            )

            posted_day = date.fromisoformat(transaction["date"])

            # Some removal events have only the transaction identity.
            removed_value = {"transaction_id": event_id}
            if rng.random() < 0.5:
                removed_value["account_id"] = account_id

            add(
                event_id + ":pending_removed",
                posted_day,
                "removed",
                removed_value,
                second=0,
            )

            transaction["transaction_id"] = event_id + "_posted"
            transaction["pending_transaction_id"] = event_id

            add(
                event_id + ":posted",
                posted_day,
                "added",
                transaction,
                second=1,
            )
        else:
            add(
                event_id + ":added",
                observed_day,
                "added",
                transaction,
            )

            if modified:
                changed_day = business_days(observed_day, 1)
                revised = dict(
                    transaction,
                    amount=round(transaction["amount"] + 1.25, 2),
                )
                add(
                    event_id + ":modified",
                    changed_day,
                    "modified",
                    revised,
                )
            elif removed:
                gone_day = business_days(observed_day, 2)
                sparse = {
                    "transaction_id": transaction["transaction_id"]
                }
                if rng.random() < 0.5:
                    sparse["account_id"] = account_id

                add(
                    event_id + ":removed",
                    gone_day,
                    "removed",
                    sparse,
                )

        # Evaluation labels are saved separately from events.
        # Exclude transactions that were later removed entirely.
        if not removed:
            labels.append({
                "customer_id": customer_id,
                "item_id": item_id,
                "account_id": account_id,
                "transaction_id": transaction["transaction_id"],
                "scenario": scenario,
                "related_transaction_id": related,
            })
            totals["label_" + scenario] += 1

        return transaction["transaction_id"]

    for customer_number in range(1, args.customers + 1):
        customer_id = f"sim_customer_{customer_number:04d}"

        customers.append({
            "customer_id": customer_id,
            "source": "synthetic",
        })

        # Every fourth customer has two institution connections.
        item_count = 2 if customer_number % 4 == 0 else 1

        for item_number in range(1, item_count + 1):
            item_id = (
                f"sim_item_{customer_number:04d}_{item_number}"
            )

            items.append({
                "customer_id": customer_id,
                "item_id": item_id,
                "institution_name": (
                    f"Simulated Bank {item_number}"
                ),
                "source": "synthetic",
            })

            # Each Item has a checking and a credit account.
            for account_number in (1, 2):
                account_id = (
                    f"sim_acct_{customer_number:04d}_"
                    f"{item_number}_{account_number}"
                )
                account_type = (
                    "checking"
                    if account_number == 1
                    else "credit"
                )

                accounts.append({
                    "customer_id": customer_id,
                    "item_id": item_id,
                    "account_id": account_id,
                    "account_type": account_type,
                    "iso_currency_code": "USD",
                    "source": "synthetic",
                })

                # Stable account differences persist across purchases.
                spending_factor = rng.uniform(0.65, 1.65)
                favorites = {
                    category: rng.sample(names.split("|"), 2)
                    for category, (_, _, names) in CATALOG.items()
                }
                past_purchases = []

                # About 120 purchases per account over six months.
                for index in range(120):
                    authorized_day = (
                        args.start_date
                        + timedelta(days=index * 179 // 120)
                    )
                    category = rng.choices(
                        CATEGORIES,
                        CATEGORY_WEIGHTS,
                        k=1,
                    )[0]

                    minimum, maximum = CATALOG[category][0]
                    merchant_names = CATALOG[category][2].split("|")

                    if rng.random() < 0.83:
                        merchant = rng.choice(favorites[category])
                    else:
                        merchant = rng.choice(merchant_names)

                    typical = (
                        math.sqrt(minimum * maximum)
                        * spending_factor
                    )
                    amount = round(
                        min(
                            maximum * 2,
                            max(
                                minimum / 2,
                                rng.lognormvariate(
                                    math.log(typical),
                                    0.45,
                                ),
                            ),
                        ),
                        2,
                    )

                    scenario = "ordinary_purchase"
                    draw = rng.random()

                    if draw < 0.012:
                        scenario = "injected_unusual_purchase"
                        unfamiliar = [
                            name for name in merchant_names
                            if name not in favorites[category]
                        ]
                        merchant = rng.choice(unfamiliar)
                        amount = round(
                            min(
                                2500,
                                amount * rng.uniform(5, 9),
                            ),
                            2,
                        )
                    elif draw < 0.045:
                        scenario = "benign_large_purchase"
                        merchant = rng.choice(
                            favorites[category]
                        )
                        amount = round(
                            min(
                                1800,
                                amount * rng.uniform(3, 6),
                            ),
                            2,
                        )

                    missing_merchant = rng.random() < 0.025
                    posted_day = business_days(
                        authorized_day,
                        rng.randint(1, 4),
                    )
                    transaction_id = (
                        f"sim_txn_{account_id}_{index:03d}"
                    )

                    transaction = {
                        "transaction_id": transaction_id,
                        "account_id": account_id,
                        "authorized_date": (
                            authorized_day.isoformat()
                        ),
                        "date": posted_day.isoformat(),
                        "amount": amount,
                        "pending": False,
                        "pending_transaction_id": None,
                        "name": (
                            merchant.upper()
                            + f" {rng.randint(1000, 9999)}"
                        ),
                        "merchant_name": (
                            None if missing_merchant else merchant
                        ),
                        "payment_channel": (
                            "online"
                            if category in (
                                "online_services",
                                "travel",
                            )
                            else rng.choices(
                                ("in store", "online"),
                                (80, 20),
                            )[0]
                        ),
                        "iso_currency_code": "USD",
                        "unofficial_currency_code": None,
                    }

                    has_pending_stage = rng.random() < 0.38

                    current_id = record(
                        customer_id,
                        item_id,
                        account_id,
                        transaction_id,
                        transaction,
                        category,
                        scenario,
                        observed_day=(
                            authorized_day
                            if has_pending_stage
                            else posted_day
                        ),
                        emit_pending=has_pending_stage,
                        modified=(
                            not has_pending_stage
                            and scenario == "ordinary_purchase"
                            and index % 73 == 2
                        ),
                        removed=(
                            not has_pending_stage
                            and scenario == "ordinary_purchase"
                            and index % 97 == 3
                        ),
                    )

                    if (
                        scenario == "ordinary_purchase"
                        and index % 97 != 3
                    ):
                        past_purchases.append(
                            (current_id, amount, posted_day)
                        )

                    # Refund only an earlier, already posted purchase.
                    settled = [
                        purchase
                        for purchase in past_purchases
                        if purchase[2] < authorized_day
                    ]

                    if (
                        account_type == "checking"
                        and index % 75 == 5
                        and settled
                    ):
                        previous_id, previous_amount, _ = (
                            rng.choice(settled)
                        )
                        refund_id = (
                            f"sim_refund_{account_id}_{index:03d}"
                        )
                        refund = {
                            "transaction_id": refund_id,
                            "account_id": account_id,
                            "authorized_date": (
                                authorized_day.isoformat()
                            ),
                            "date": authorized_day.isoformat(),
                            "amount": -previous_amount,
                            "pending": False,
                            "pending_transaction_id": None,
                            "name": "MERCHANT REFUND",
                            "merchant_name": None,
                            "payment_channel": "other",
                            "iso_currency_code": "USD",
                            "unofficial_currency_code": None,
                        }

                        record(
                            customer_id,
                            item_id,
                            account_id,
                            refund_id,
                            refund,
                            None,
                            "refund",
                            authorized_day,
                            related=previous_id,
                        )

                # Recurring transactions are separate from purchases.
                if account_type == "checking":
                    for period in range(0, 180, 14):
                        pay_day = business_days(
                            args.start_date
                            + timedelta(days=period),
                            1,
                        )
                        payroll_id = (
                            f"sim_pay_{account_id}_{period:03d}"
                        )
                        payroll = {
                            "transaction_id": payroll_id,
                            "account_id": account_id,
                            "authorized_date": pay_day.isoformat(),
                            "date": pay_day.isoformat(),
                            "amount": -round(
                                rng.uniform(800, 2100)
                                * spending_factor,
                                2,
                            ),
                            "pending": False,
                            "pending_transaction_id": None,
                            "name": "PAYROLL DIRECT DEP",
                            "merchant_name": None,
                            "payment_channel": "other",
                            "iso_currency_code": "USD",
                            "unofficial_currency_code": None,
                        }
                        record(
                            customer_id,
                            item_id,
                            account_id,
                            payroll_id,
                            payroll,
                            "INCOME",
                            "payroll",
                            pay_day,
                        )

                    for month in range(6):
                        month_number = (
                            args.start_date.month - 1 + month
                        )
                        first = date(
                            args.start_date.year
                            + month_number // 12,
                            month_number % 12 + 1,
                            1,
                        )

                        bills = (
                            (
                                0,
                                "RENT PAYMENT",
                                rng.uniform(650, 1800)
                                * spending_factor,
                            ),
                            (
                                11,
                                "UTILITY BILL",
                                rng.uniform(55, 210)
                                * spending_factor,
                            ),
                            (
                                19,
                                "STREAMBOX MONTHLY",
                                rng.uniform(8, 20),
                            ),
                        )

                        for offset, description, amount in bills:
                            bill_day = first + timedelta(
                                days=offset
                            )
                            bill_id = (
                                f"sim_bill_{account_id}_"
                                f"{month}_{offset}"
                            )
                            bill = {
                                "transaction_id": bill_id,
                                "account_id": account_id,
                                "authorized_date": (
                                    bill_day.isoformat()
                                ),
                                "date": bill_day.isoformat(),
                                "amount": round(amount, 2),
                                "pending": False,
                                "pending_transaction_id": None,
                                "name": description,
                                "merchant_name": (
                                    "Streambox Media"
                                    if offset == 19
                                    else None
                                ),
                                "payment_channel": (
                                    "online"
                                    if offset == 19
                                    else "other"
                                ),
                                "iso_currency_code": "USD",
                                "unofficial_currency_code": None,
                            }

                            record(
                                customer_id,
                                item_id,
                                account_id,
                                bill_id,
                                bill,
                                (
                                    "GENERAL_MERCHANDISE"
                                    if offset == 19
                                    else "RENT_AND_UTILITIES"
                                ),
                                "recurring_bill",
                                bill_day,
                            )

    # Replay order is when the simulated system learned of changes.
    events.sort(
        key=lambda event: (
            event["observed_at"],
            event["event_id"],
        )
    )

    for filename, rows in (
        ("customers", customers),
        ("items", items),
        ("accounts", accounts),
        ("events", events),
        ("evaluation_labels", labels),
    ):
        write_jsonl(
            args.output / f"{filename}.jsonl",
            rows,
        )

    print(
        f"Seed: {args.seed}; customers: {len(customers)}; "
        f"items: {len(items)}; accounts: {len(accounts)}"
    )
    print(
        f"Change events: {len(events)}; "
        f"evaluation rows: {len(labels)}"
    )
    print(f"By type/scenario: {dict(totals)}")
    print(f"Output: {args.output}")


if __name__ == "__main__":
    main()
