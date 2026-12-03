import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen


if len(sys.argv) != 2:
    raise SystemExit("Usage: python create_transaction.py CUSTOMER_ID")

customer_id = sys.argv[1]

if os.environ.get("PLAID_ENV") != "sandbox":
    raise SystemExit("This script only runs with PLAID_ENV=sandbox")

# Find the saved Item belonging to this project customer.
items = []

for path in Path("/data").glob("plaid_item*.json"):
    item = json.loads(path.read_text())

    if item.get("customer_id") == customer_id:
        items.append(item)

if len(items) != 1:
    raise SystemExit(
        f"Expected one saved Item for {customer_id}; found {len(items)}"
    )

# Plaid requires transaction and posting dates. Use today's UTC date.
today = datetime.now(timezone.utc).date().isoformat()

body = {
    "client_id": os.environ["PLAID_CLIENT_ID"],
    "secret": os.environ["PLAID_SECRET"],
    "access_token": items[0]["access_token"],
    "transactions": [
        {
            "date_transacted": today,
            "date_posted": today,
            "amount": 1999.99,
            "description": "FG_DEMO_HIGH_VALUE",
            "iso_currency_code": "USD",
        }
    ],
}

request = Request(
    "https://sandbox.plaid.com/sandbox/transactions/create",
    data=json.dumps(body).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)

with urlopen(request, timeout=30) as response:
    response.read()

print(f"Created one Sandbox transaction for {customer_id}.")
