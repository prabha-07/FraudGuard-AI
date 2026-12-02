import json
import os
import tempfile
import urllib.request
from pathlib import Path
from urllib.error import HTTPError

STATE_FILE = Path("/data/plaid_item.json")
OUTPUT_FILE = Path("/data/transactions.jsonl")

if os.getenv("PLAID_ENV") != "sandbox":
    raise SystemExit("PLAID_ENV must be sandbox")

state = json.loads(STATE_FILE.read_text())
cursor = state["cursor"]
changes = {"added": [], "modified": [], "removed": []}
pages = 0

try:
    while True:
        body = {
            "client_id": os.environ["PLAID_CLIENT_ID"],
            "secret": os.environ["PLAID_SECRET"],
            "access_token": state["access_token"],
            "count": 500,
        }

        if cursor is not None:
            body["cursor"] = cursor

        request = urllib.request.Request(
            "https://sandbox.plaid.com/transactions/sync",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )

        with urllib.request.urlopen(request, timeout=30) as response:
            page = json.load(response)

        pages += 1

        for change_type in changes:
            changes[change_type].extend(page[change_type])

        cursor = page["next_cursor"]

        if not page["has_more"]:
            break

except HTTPError as error:
    details = json.load(error)
    raise SystemExit(
        f"Plaid API error: {details.get('error_code', error.code)}"
    )

if not cursor:
    raise SystemExit("Transaction history is not ready yet; retry later.")

total = sum(len(items) for items in changes.values())

if total:
    descriptor = os.open(
        OUTPUT_FILE,
        os.O_WRONLY | os.O_CREAT | os.O_APPEND,
        0o600,
    )

    with os.fdopen(descriptor, "w") as output:
        for change_type, transactions in changes.items():
            for transaction in transactions:
                event = {
                    "customer_id": state["customer_id"],
                    "item_id": state["item_id"],
                    "change_type": change_type,
                    "transaction": transaction,
                }
                output.write(json.dumps(event) + "\n")

        output.flush()
        os.fsync(output.fileno())

state["cursor"] = cursor

with tempfile.NamedTemporaryFile(
    mode="w",
    dir=STATE_FILE.parent,
    prefix=".item-",
    delete=False,
) as temporary:
    json.dump(state, temporary)
    temporary.flush()
    os.fsync(temporary.fileno())
    temporary_name = temporary.name

os.replace(temporary_name, STATE_FILE)

print(f"Fetched {pages} page(s).")
print(
    f"Saved {len(changes['added'])} added, "
    f"{len(changes['modified'])} modified, "
    f"{len(changes['removed'])} removed transaction changes."
)
