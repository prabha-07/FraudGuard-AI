import json
import os
import urllib.request
from pathlib import Path
from urllib.error import HTTPError
from customer import STATE_FILE

if os.getenv("PLAID_ENV") != "sandbox":
    raise SystemExit("PLAID_ENV must be sandbox")

with STATE_FILE.open() as file:
    state = json.load(file)

body = {
    "client_id": os.environ["PLAID_CLIENT_ID"],
    "secret": os.environ["PLAID_SECRET"],
    "access_token": state["access_token"],
}

request = urllib.request.Request(
    "https://sandbox.plaid.com/transactions/refresh",
    data=json.dumps(body).encode("utf-8"),
    headers={"Content-Type": "application/json"},
)

try:
    with urllib.request.urlopen(request, timeout=90) as response:
        json.load(response)
except HTTPError as error:
    details = json.load(error)
    raise SystemExit(
        f"Plaid API error: {details.get('error_code', error.code)}"
    )

print(f"Plaid accepted a refresh for {state['customer_id']}.")
