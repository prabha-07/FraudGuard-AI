import json
import os
import urllib.request
from pathlib import Path
from urllib.error import HTTPError
from customer import STATE_FILE, customer_id, sandbox_username

PLAID_URL = "https://sandbox.plaid.com"


def plaid_post(path, payload):
    body = {
        "client_id": os.environ["PLAID_CLIENT_ID"],
        "secret": os.environ["PLAID_SECRET"],
    }
    body.update(payload)

    request = urllib.request.Request(
        PLAID_URL + path,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )

    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


if os.getenv("PLAID_ENV") != "sandbox":
    raise SystemExit("PLAID_ENV must be sandbox")

if not os.getenv("PLAID_CLIENT_ID") or not os.getenv("PLAID_SECRET"):
    raise SystemExit("Plaid Client ID or Sandbox secret is missing")

if STATE_FILE.exists():
    print(f"Item already saved for {customer_id}; reusing it.")
    raise SystemExit(0)

try:
    created = plaid_post(
        "/sandbox/public_token/create",
        {
            "institution_id": "ins_109508",
            "initial_products": ["transactions"],
            "options": {
                "override_username": sandbox_username,
                "override_password": "pass_good",
            },
        },
    )

    exchanged = plaid_post(
        "/item/public_token/exchange",
        {"public_token": created["public_token"]},
    )
except HTTPError as error:
    details = json.load(error)
    raise SystemExit(
        f"Plaid API error: {details.get('error_code', error.code)}"
    )

state = {
    "customer_id": customer_id,
    "item_id": exchanged["item_id"],
    "access_token": exchanged["access_token"],
    "cursor": None,
}

file_descriptor = os.open(
    STATE_FILE,
    os.O_WRONLY | os.O_CREAT | os.O_EXCL,
    0o600,
)
with os.fdopen(file_descriptor, "w") as file:
    json.dump(state, file)

print("Created and saved a Sandbox Item for {customer_id}.")
