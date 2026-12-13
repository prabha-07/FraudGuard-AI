import os
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener
import json
from pathlib import Path

import streamlit as st


CASE_DIR = Path("/cases")


def load_cases():
    cases = []

    for path in CASE_DIR.glob("*-case.json"):
        try:
            case = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue

        if (
            isinstance(case, dict)
            and case.get("alert_id")
            and isinstance(case.get("source_alert"), dict)
            and isinstance(case.get("analyst_review"), dict)
        ):
            cases.append(case)

    return sorted(
        cases,
        key=lambda case: case.get("created_at", ""),
        reverse=True,
    )


def money(value):
    try:
        return f"${float(value):,.2f}"
    except (TypeError, ValueError):
        return "—"


def score(value):
    try:
        return f"{float(value):.4f}"
    except (TypeError, ValueError):
        return "—"


def show_items(items):
    if not items:
        st.caption("None recorded.")
        return

    for item in items:
        st.write(f"• {item}")


st.set_page_config(
    page_title="FraudGuard | Analyst workspace",
    layout="wide",
)

st.html(Path(__file__).with_name("styles.css"))

st.html(
    """
    <div class="fg-hero">
        <div class="eyebrow">FRAUDGUARD / ANALYST WORKSPACE</div>
        <h1>Investigation queue</h1>
        <p>Review anomaly candidates, inspect the supporting facts,
        and decide which checks a human analyst should perform.</p>
    </div>
    """
)

cases = load_cases()

st.sidebar.title("FraudGuard")
st.sidebar.caption("Analyst workspace · read-only")
account_by_customer = {}

with Path("/accounts.jsonl").open() as account_file:
    for line in account_file:
        row = json.loads(line)

        if (
            row.get("source") == "synthetic"
            and row.get("iso_currency_code") == "USD"
        ):
            account_by_customer.setdefault(
                row["customer_id"],
                row["account_id"],
            )

test_customers = sorted(account_by_customer)[:50]

with st.sidebar.expander(
    "Submit synthetic transaction",
    expanded=False,
):
    st.caption(
        "For the concurrency evaluation. "
        "This publishes a new simulated transaction."
    )

    with st.form("synthetic_submission"):
        customer_id = st.selectbox(
            "Synthetic customer",
            test_customers,
        )
        amount = st.number_input(
            "Amount (USD)",
            min_value=0.01,
            max_value=25000.00,
            value=82.60,
            step=1.00,
        )
        submitted = st.form_submit_button(
            "Submit transaction",
            use_container_width=True,
        )

    if submitted:
        request = Request(
            os.environ["TRANSACTION_API_URL"]
            + "/v1/transactions",
            data=json.dumps({
                "customer_id": customer_id,
                "account_id": account_by_customer[
                    customer_id
                ],
                "amount": amount,
            }).encode(),
            headers={
                "Content-Type": "application/json"
            },
            method="POST",
        )

        # VM-internal service calls must not use
        # any host HTTP proxy settings.
        opener = build_opener(ProxyHandler({}))

        try:
            with opener.open(
                request,
                timeout=35,
            ) as response:
                result = json.load(response)

            st.success(
                "Kafka accepted transaction "
                f"{result['event_id']}."
            )

        except HTTPError as error:
            try:
                result = json.load(error)
            except ValueError:
                result = {}

            if (
                error.code == 503
                and result.get("error")
                == "Server Busy"
            ):
                st.error(
                    "Server Busy (503). "
                    "Please retry shortly."
                )
            else:
                st.error(
                    f"Submission failed "
                    f"({error.code}): "
                    f"{result.get('error', 'unknown')}"
                )

        except URLError as error:
            st.error(
                f"Submission service unavailable: "
                f"{error.reason}"
            )

st.sidebar.button("Refresh cases", use_container_width=True)

if not cases:
    st.info(
        "No investigation reports found. This dashboard reads "
        "/data/investigations/*-case.json on the CPU VM."
    )
    st.stop()

case_by_id = {case["alert_id"]: case for case in cases}


def case_label(case_id):
    alert = case_by_id[case_id]["source_alert"]
    return (
        f"{alert.get('customer_id', 'Unknown customer')} · "
        f"{alert.get('transaction_date', 'Unknown date')} · "
        f"{case_id[:8]}"
    )


selected_id = st.sidebar.selectbox(
    "Open a case",
    list(case_by_id),
    format_func=case_label,
)

case = case_by_id[selected_id]
alert = case["source_alert"]
review = case["analyst_review"]

pending = sum(
    item.get("status") == "pending_human_review"
    for item in cases
)
customers = {
    item["source_alert"].get("customer_id")
    for item in cases
}

metric1, metric2, metric3 = st.columns(3)

with metric1:
    with st.container(border=True):
        st.metric("Investigation cases", len(cases))

with metric2:
    with st.container(border=True):
        st.metric("Awaiting human review", pending)

with metric3:
    with st.container(border=True):
        st.metric("Customers represented", len(customers))

st.subheader("Case queue")

queue = [
    {
        "Date": item["source_alert"].get("transaction_date"),
        "Customer": item["source_alert"].get("customer_id"),
        "Amount": item["source_alert"].get("amount"),
        "Score": item["source_alert"].get("score"),
        "Status": item.get("status", "unknown")
            .replace("_", " ")
            .title(),
        "Case ID": item["alert_id"][:8],
    }
    for item in cases
]

st.dataframe(
    queue,
    hide_index=True,
    width="stretch",
    column_config={
        "Amount": st.column_config.NumberColumn(
            "Amount", format="$%.2f"
        ),
        "Score": st.column_config.NumberColumn(
            "Score", format="%.4f"
        ),
    },
)

st.caption("Choose a case in the sidebar to inspect its report.")
st.divider()

title_col, status_col = st.columns([3, 1])

with title_col:
    st.subheader(
        f"Case review · {alert.get('customer_id', 'Unknown customer')}"
    )
    st.caption(
        f"Transaction {alert.get('transaction_id', 'unknown')}  ·  "
        f"Case {selected_id}"
    )

with status_col:
    st.info("Pending human review")

detail1, detail2, detail3, detail4 = st.columns(4)

with detail1:
    with st.container(border=True):
        st.metric("Transaction", money(alert.get("amount")))

with detail2:
    with st.container(border=True):
        st.metric("Prior outflow mean", money(alert.get("prior_mean")))

with detail3:
    with st.container(border=True):
        st.metric("Anomaly score", score(alert.get("score")))

with detail4:
    with st.container(border=True):
        st.metric("Alert threshold", score(alert.get("threshold")))

st.caption(
    "A lower Isolation Forest score is more unusual. The score is "
    "not a fraud probability or a fraud determination."
)

evidence_tab, investigation_tab, checks_tab, raw_tab = st.tabs(
    ["Evidence", "Investigation", "Analyst checks", "Source record"]
)

with evidence_tab:
    left, right = st.columns([1.4, 1])

    with left:
        with st.container(border=True):
            st.subheader("Recorded observations")
            show_items(review.get("observations", []))

    with right:
        with st.container(border=True):
            st.subheader("Case details")
            st.write(
                "**Transaction date:** "
                f"{alert.get('transaction_date', 'unknown')}"
            )
            st.write(
                f"**Source:** {alert.get('source', 'unknown')}"
            )
            st.write(
                f"**Model:** {alert.get('model_version', 'unknown')}"
            )
            st.write(
                f"**Account:** {alert.get('account_id', 'unknown')}"
            )
            st.write(
                f"**Item:** {alert.get('item_id', 'unknown')}"
            )
    warehouse = case.get("postgresql_warehouse_evidence")

    if warehouse is None:
        st.caption(
            "This case was created before PostgreSQL evidence "
            "was added to investigations."
        )
    else:
        customer = warehouse.get("customer") or {}
        item = warehouse.get("item") or {}
        account = warehouse.get("account") or {}
        account_context = (
            warehouse.get("matched_account_context") or {}
        )

        st.divider()
        st.subheader("PostgreSQL account evidence")
        st.caption(
            "The profile was read during investigation and may "
            "have changed since the alert. The ledger sample "
            "contains events observed before the alert; multiple "
            "events can describe one transaction."
        )

        st.dataframe(
            [{
                "Customer": customer.get("customer_id"),
                "Institution": (
                    item.get("institution_name") or "Unknown"
                ),
                "Account": account.get("account_id"),
                "Account type": (
                    account.get("account_type") or "Unknown"
                ),
                "Currency": (
                    account.get("iso_currency_code") or "Unknown"
                ),
            }],
            hide_index=True,
            width="stretch",
        )

        context_cols = st.columns(3)
        with context_cols[0]:
            st.metric(
                "Prior posted outflows",
                str(account_context.get("prior_count", "—")),
            )
        with context_cols[1]:
            st.metric(
                "Prior seven days",
                str(account_context.get("prior_7d_count", "—")),
            )
        with context_cols[2]:
            st.metric(
                "Prior matching 90 days",
                str(
                    account_context.get(
                        "prior_matching_90d_count", "—"
                    )
                ),
            )

        st.subheader("Recent account ledger events")
        prior_events = warehouse.get(
            "recent_prior_account_events"
        ) or []

        if prior_events:
            st.dataframe(
                [
                    {
                        "Observed": row.get("observed_at"),
                        "Date": row.get("transaction_date"),
                        "Amount": row.get("amount"),
                        "Merchant": row.get("merchant_name"),
                        "Transaction": row.get("transaction_id"),
                    }
                    for row in prior_events
                ],
                hide_index=True,
                width="stretch",
                column_config={
                    "Amount": st.column_config.NumberColumn(
                        "Amount", format="$%.2f"
                    ),
                },
            )
            st.caption(
                f"Showing {len(prior_events)} recent ledger "
                "events, capped at 12."
            )
        else:
            st.caption(
                "No earlier posted account events were returned."
            )

        with st.expander("Customer's recorded accounts"):
            st.dataframe(
                warehouse.get("customer_accounts") or [],
                hide_index=True,
                width="stretch",
            )
with investigation_tab:
    left, right = st.columns(2)

    with left:
        with st.container(border=True):
            st.subheader("Possible benign explanations")
            st.caption("Hypotheses to verify, not established facts.")
            show_items(
                review.get("plausible_benign_explanations", [])
            )

    with right:
        with st.container(border=True):
            st.subheader("Missing information")
            show_items(review.get("missing_information", []))

    st.warning(
        "This case does not provide a weekend frequency baseline. "
        "Do not treat a suggested weekend comparison as an observation."
    )

with checks_tab:
    with st.container(border=True):
        st.subheader("Recommended checks")
        show_items(review.get("recommended_checks", []))

    st.caption(
        "Recommendation: human review. Checking an item here does "
        "not record a decision or change the case."
    )

with raw_tab:
    with st.expander("Model input features"):
        st.json(alert.get("features", {}))

    with st.expander("Investigator notes · unverified"):
        st.write(case.get("investigator_notes_unverified", ""))

    st.download_button(
        "Download case JSON",
        data=json.dumps(case, indent=2),
        file_name=f"{selected_id}-case.json",
        mime="application/json",
    )
