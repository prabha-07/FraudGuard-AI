import json
import sys
from pathlib import Path

roster = json.loads(Path("/app/users.json").read_text())

if len(sys.argv) != 2 or sys.argv[1] not in roster:
    raise SystemExit(
        "Provide a customer ID from users.json, "
        "for example: python app.py customer_002"
    )

customer_id = sys.argv[1]
sandbox_username = roster[customer_id]

STATE_FILE = (
    Path("/data/plaid_item.json")
    if customer_id == "customer_001"
    else Path(f"/data/plaid_item_{customer_id}.json")
)
