"""Recovery simulation UI for the three-node distributed database.

Run from the repository root:
    streamlit run "Recovery Simulation/app.py" --server.port 8503

The shared engine and recovery-case orchestration helpers are provided by
common.simulation. The write-ahead log and event replay implementation is
provided by common.recovery and is invoked through those shared helpers.
"""

from __future__ import annotations

import json
import sys
import tomllib
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.simulation import (  # noqa: E402
    NODE_LABELS,
    NODE_ORDER,
    build_engines,
    check_engine_nodes,
    get_recovery_log_records,
    get_recovery_logs_for_transaction,
    read_recovery_test_row,
    run_recovery_case_1,
    run_recovery_case_2,
    run_recovery_case_3,
    run_recovery_case_4,
)


st.set_page_config(
    page_title="Recovery Simulation",
    page_icon="♻️",
    layout="wide",
    initial_sidebar_state="expanded",
)

LOCAL_SECRETS = Path(__file__).resolve().parent / ".streamlit" / "secrets.toml"
FALLBACK_SECRETS = ROOT / "Node 0" / ".streamlit" / "secrets.toml"

NODE_DESCRIPTIONS = {
    "node0": "Central node — complete transaction copy",
    "node1": "Even trans_id fragment",
    "node2": "Odd trans_id fragment",
}

CASE_INFO = {
    1: {
        "name": "Fragment → Central replication failure",
        "source": "Node 2",
        "target": "Node 0",
        "purpose": (
            "Node 0 is treated as unavailable. Node 2 commits an odd-ID "
            "transaction and records the missed replication in recovery_log."
        ),
    },
    2: {
        "name": "Central node recovery",
        "source": "Node 2",
        "target": "Node 0",
        "purpose": (
            "Node 0 becomes available again and replays committed pending "
            "events from Node 2's recovery log."
        ),
    },
    3: {
        "name": "Central → Fragment replication failure",
        "source": "Node 0",
        "target": "Node 1",
        "purpose": (
            "Node 1 is treated as unavailable. Node 0 commits an even-ID "
            "transaction and leaves its replication event pending."
        ),
    },
    4: {
        "name": "Fragment node recovery",
        "source": "Node 0",
        "target": "Node 1",
        "purpose": (
            "Node 1 becomes available again and replays the committed pending "
            "event from Node 0, using event_id to prevent duplicate application."
        ),
    },
}


@st.cache_data(show_spinner=False)
def load_nodes() -> dict[str, dict[str, Any]]:
    """Load the same three-node credentials used by the other simulations."""
    config_path = LOCAL_SECRETS if LOCAL_SECRETS.exists() else FALLBACK_SECRETS
    if not config_path.exists():
        raise FileNotFoundError(
            "No secrets.toml was found. Create "
            f"{LOCAL_SECRETS} or provide {FALLBACK_SECRETS}."
        )

    with config_path.open("rb") as handle:
        data = tomllib.load(handle)

    nodes: dict[str, dict[str, Any]] = {}
    missing_sections: list[str] = []
    for node_name in NODE_ORDER:
        node = data.get(node_name)
        if not isinstance(node, dict):
            missing_sections.append(f"[{node_name}]")
            continue

        required = ("host", "port", "user", "password", "database")
        missing_keys = [key for key in required if key not in node]
        if missing_keys:
            raise ValueError(
                f"{config_path}: {node_name} is missing "
                + ", ".join(missing_keys)
            )

        nodes[node_name] = {
            "host": str(node["host"]),
            "port": int(node["port"]),
            "user": str(node["user"]),
            "password": str(node["password"]),
            "database": str(node["database"]),
        }

    if missing_sections:
        raise ValueError(
            f"{config_path} is missing sections: "
            + ", ".join(missing_sections)
        )
    return nodes


@st.cache_resource(show_spinner=False)
def get_engines(config_items: tuple):
    """Reuse the common.simulation SQLAlchemy engine factory."""
    configs = {name: dict(items) for name, items in config_items}
    return build_engines(configs)


def node_is_online(status: dict, node_name: str) -> bool:
    return bool(status.get(node_name, {}).get("online"))


def render_write_result(case_data: dict) -> None:
    result = case_data["write"]
    summary = [{
        "Transaction ID": case_data["trans_id"],
        "Operation": result.get("operation", "INSERT"),
        "Source": NODE_LABELS.get(
            result.get("source_node"), result.get("source_node")
        ),
        "Target": NODE_LABELS.get(
            result.get("target_node"), result.get("target_node")
        ),
        "Local transaction": result.get("local_status"),
        "Replication": result.get("replication_status"),
    }]

    st.markdown("**Write and replication result**")
    st.dataframe(
        pd.DataFrame(summary),
        width="stretch",
        hide_index=True,
    )

    replication_status = result.get("replication_status")
    if replication_status == "PENDING":
        st.warning(
            "The source transaction was committed, but replication is pending. "
            "The recovery event can be replayed when the destination returns."
        )
    elif replication_status == "DONE":
        st.success(
            "The local transaction committed and replication completed."
        )
    else:
        st.info(f"Replication status: {replication_status}")

    if result.get("replication_error"):
        st.caption(f"Replication detail: {result['replication_error']}")
    if result.get("event_id"):
        st.caption(f"Recovery event ID: `{result['event_id']}`")
    if result.get("tx_id"):
        st.caption(f"Recovery transaction ID: `{result['tx_id']}`")


def render_recovery_result(case_data: dict) -> None:
    result = case_data["recovery"]
    metrics = st.columns(4)
    metrics[0].metric("Pending found", result.get("found", 0))
    metrics[1].metric("Applied", result.get("applied", 0))
    metrics[2].metric("Already received", result.get("already_received", 0))
    metrics[3].metric("Failed", len(result.get("failed", [])))

    failed = result.get("failed", [])
    if failed:
        st.error("Some recovery events could not be applied.")
        st.dataframe(
            pd.DataFrame(failed),
            width="stretch",
            hide_index=True,
        )
    elif result.get("found", 0) == 0:
        st.info(
            "No pending replication events were found for this source and target."
        )
    else:
        st.success("Pending replication events were processed successfully.")


def render_case_result(case_data: dict) -> None:
    case_number = int(case_data["case"])
    st.subheader(f"Case {case_number} — {case_data['title']}")
    st.caption(
        f"Source: {CASE_INFO[case_number]['source']} | "
        f"Target: {CASE_INFO[case_number]['target']} | "
        f"Transaction ID: {case_data['trans_id']}"
    )
    st.write(case_data["description"])

    if "write" in case_data:
        render_write_result(case_data)
    else:
        render_recovery_result(case_data)

    # Use the state captured immediately after this case. This keeps Case 1
    # and Case 3 in their pre-recovery state when Run All later runs Case 2/4.
    node_rows = case_data.get("node_rows")
    if node_rows is None:
        node_rows = read_recovery_test_row(engines, case_data["trans_id"])
    log_rows = case_data.get("log_records")
    if log_rows is None:
        log_rows = get_recovery_logs_for_transaction(
            engines, case_data["trans_id"]
        )

    st.markdown("**Final database state**")
    st.dataframe(pd.DataFrame(node_rows), width="stretch", hide_index=True)

    st.markdown("**Transaction recovery log**")
    if log_rows:
        st.dataframe(pd.DataFrame(log_rows), width="stretch", hide_index=True)
    else:
        st.info("No recovery log entries were found for this transaction.")


def _capture_case_evidence(case_data: dict) -> dict:
    """Capture node rows and recovery logs immediately after one case."""
    trans_id = int(case_data["trans_id"])
    try:
        case_data["node_rows"] = read_recovery_test_row(engines, trans_id)
    except Exception as error:
        case_data["node_rows"] = []
        case_data["evidence_error"] = f"Could not read node state: {error}"

    try:
        case_data["log_records"] = get_recovery_logs_for_transaction(
            engines, trans_id
        )
    except Exception as error:
        case_data["log_records"] = []
        previous = case_data.get("evidence_error", "")
        case_data["evidence_error"] = (
            f"{previous}; could not read recovery logs: {error}"
        ).strip("; ")
    return case_data


def _report_cell(value: Any) -> str:
    """Convert database values to single-line, pipe-safe Markdown cells."""
    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple)):
        value = json.dumps(value, ensure_ascii=False, default=str)
    elif isinstance(value, datetime):
        value = value.isoformat(sep=" ")
    return (
        str(value)
        .replace("|", r"\|")
        .replace("\r", " ")
        .replace("\n", " ")
    )


def _append_markdown_table(
    lines: list[str], headers: list[str], rows: list[dict[str, Any]]
) -> None:
    """Append a Markdown table using the same plain-table style as Concurrency."""
    if not rows:
        lines.append("_No records available._")
        return
    lines.append("| " + " | ".join(headers) + " |")
    lines.append("| " + " | ".join("---" for _ in headers) + " |")
    for row in rows:
        lines.append(
            "| "
            + " | ".join(_report_cell(row.get(header, "")) for header in headers)
            + " |"
        )


def _parse_report_time(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if value is None:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def _format_report_time(value: Any) -> str:
    parsed = _parse_report_time(value)
    if parsed is not None:
        return parsed.strftime("%H:%M:%S.%f")[:-3]
    return _report_cell(value)


def _case_nodes(case_number: int) -> tuple[str, str]:
    """Return the known source/target node keys for the four recovery cases."""
    if case_number in (1, 2):
        return "node2", "node0"
    return "node0", "node1"


def _timeline_rows(
    case_number: int, log_rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Turn timestamped START/WRITE/COMMIT and delivery records into events."""
    source_key, target_key = _case_nodes(case_number)
    source_label = NODE_LABELS[source_key]
    target_label = NODE_LABELS[target_key]
    events: list[tuple[float, int, dict[str, Any]]] = []
    sequence = 0

    for record in log_rows:
        if not isinstance(record, dict) or record.get("Error"):
            continue

        log_type = str(record.get("log_type") or "").upper()
        node_key = str(record.get("node_id") or "")
        node_label = NODE_LABELS.get(node_key, record.get("Database", node_key or "Unknown"))
        tx_id = str(record.get("tx_id") or "")
        tx_label = f"Recovery TX {tx_id[:8]}" if tx_id else "Recovery transaction"
        when = record.get("created_time")
        parsed_when = _parse_report_time(when)
        sort_time = parsed_when.timestamp() if parsed_when else float("inf")
        operation = str(record.get("operation") or "WRITE").upper()
        event_id = str(record.get("event_id") or "")

        if log_type == "START":
            action = "START"
            value = (
                "Source transaction started"
                if node_key == source_key
                else "Replica transaction started"
            )
        elif log_type == "WRITE":
            if node_key == target_key:
                action = f"Apply replicated WRITE ({operation})"
                value = f"Event {event_id[:8]} recorded" if event_id else "Replica write recorded"
            else:
                action = f"WRITE-AHEAD LOG ({operation})"
                replication_status = str(record.get("replication_status") or "PENDING").upper()
                # A source WRITE row is updated to DONE after later catch-up.
                # At its original created_time the event was still PENDING;
                # the separate REPLICATION ACK row records the later DONE.
                initial_status = (
                    "PENDING"
                    if replication_status == "DONE" and record.get("delivered_at")
                    else replication_status
                )
                value = f"{initial_status} → {target_label}"
        elif log_type == "COMMIT":
            action = "COMMIT"
            value = (
                "Source transaction committed"
                if node_key == source_key
                else "Replica transaction committed"
            )
        elif log_type == "ABORT":
            action = "ABORT"
            value = "Transaction aborted"
        elif log_type == "CHECKPOINT":
            action = "CHECKPOINT"
            value = "Recovery checkpoint recorded"
        else:
            action = log_type or "RECOVERY LOG"
            value = "Recovery log record"

        sequence += 1
        events.append((sort_time, sequence, {
            "Time": _format_report_time(when),
            "Transaction": tx_label,
            "Node": node_label,
            "Action": action,
            "Value": value,
            "Wait (s)": "",
        }))

        # delivered_at is the actual acknowledgement timestamp written after
        # the replica accepted the event. It is not a measured wait duration.
        delivered_at = record.get("delivered_at")
        if log_type == "WRITE" and delivered_at:
            delivered_time = _parse_report_time(delivered_at)
            delivered_sort = (
                delivered_time.timestamp() if delivered_time else sort_time
            )
            sequence += 1
            events.append((delivered_sort, sequence, {
                "Time": _format_report_time(delivered_at),
                "Transaction": tx_label,
                "Node": node_label,
                "Action": "REPLICATION ACK",
                "Value": f"DONE → {target_label}",
                "Wait (s)": "",
            }))

    events.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in events]


def _expected_state(case_number: int, node_key: str) -> str:
    source_key, target_key = _case_nodes(case_number)
    if node_key == source_key:
        return "Present"
    if node_key == target_key:
        return "No row (pending)" if case_number in (1, 3) else "Present"
    return "No row"


def _build_final_state_rows(
    case_number: int, node_rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    rows = []
    for node_key in NODE_ORDER:
        node_label = NODE_LABELS[node_key]
        actual = next(
            (row for row in node_rows if row.get("Node") == node_label), {}
        )
        rows.append({
            "Node": node_label,
            "Status": actual.get("Status", "Unavailable"),
            "trans_id": actual.get("trans_id", ""),
            "account_id": actual.get("account_id", ""),
            "newdate": actual.get("newdate", ""),
            "amount": actual.get("amount", ""),
            "balance": actual.get("balance", ""),
            "Expected": _expected_state(case_number, node_key),
        })
    return rows


def _case_verdict(
    case_number: int,
    case_data: dict[str, Any],
    node_rows: list[dict[str, Any]],
) -> str:
    source_key, target_key = _case_nodes(case_number)
    states = {row.get("Node"): row.get("Status") for row in node_rows}
    source_status = states.get(NODE_LABELS[source_key])
    target_status = states.get(NODE_LABELS[target_key])

    if "write" in case_data:
        write = case_data.get("write", {})
        local_status = str(write.get("local_status") or "").upper()
        replication_status = str(write.get("replication_status") or "").upper()
        if (
            local_status == "COMMITTED"
            and replication_status == "PENDING"
            and source_status == "Present"
            and target_status == "No row"
        ):
            return "EXPECTED — LOCAL COMMIT; REPLICATION PENDING"
        if (
            local_status == "COMMITTED"
            and replication_status == "DONE"
            and source_status == "Present"
            and target_status == "Present"
        ):
            return "REPLICATED"
        return "CHECK REQUIRED — WRITE STATE DOES NOT MATCH EXPECTATION"

    recovery = case_data.get("recovery", {})
    failed = recovery.get("failed", []) or []
    if not failed and source_status == "Present" and target_status == "Present":
        return "RECOVERED — REPLICATION CAUGHT UP"
    return "RECOVERY INCOMPLETE — CHECK FAILED EVENTS AND NODE STATE"


def format_recovery_report(results: dict) -> str:
    """Build a timestamped, event-by-event Markdown report like CONCURRENCY_REPORT.md."""
    generated = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    included = [number for number in (1, 2, 3, 4) if number in results]
    lines = [
        "# Recovery and Replication Report",
        "",
        f"Generated: {generated}",
        "",
        "Node 0 stores the central transaction copy. Node 1 owns even `trans_id` "
        "values, and Node 2 owns odd `trans_id` values. Cases 1 and 3 show a "
        "committed local write while replication is pending; Cases 2 and 4 "
        "restore the target node and replay the pending event.",
        "",
        "## Recovery scenarios",
        "",
        "| Case | Scenario | Replication path | Expected result |",
        "|---|---|---|---|",
    ]

    for case_number in included:
        info = CASE_INFO[case_number]
        expected = (
            "Local commit; remote event pending"
            if case_number in (1, 3)
            else "Replay pending event; both copies present"
        )
        lines.append(
            f"| Case {case_number} | {_report_cell(info['name'])} | "
            f"{_report_cell(info['source'])} → {_report_cell(info['target'])} | "
            f"{_report_cell(expected)} |"
        )

    for case_number in included:
        case_data = results[case_number]
        info = CASE_INFO[case_number]
        trans_id = case_data.get("trans_id", "")
        source_key, target_key = _case_nodes(case_number)
        source_label = NODE_LABELS[source_key]
        target_label = NODE_LABELS[target_key]

        node_rows = case_data.get("node_rows")
        if node_rows is None:
            node_rows = read_recovery_test_row(engines, trans_id)
        log_rows = case_data.get("log_records")
        if log_rows is None:
            log_rows = get_recovery_logs_for_transaction(engines, trans_id)

        lines.extend([
            "",
            f"## Case {case_number} - {_report_cell(info['name'])}",
            "",
            _report_cell(case_data.get("description") or info["purpose"]),
            "",
            f"Transaction ID: `{_report_cell(trans_id)}`",
            f"Replication path: {source_label} → {target_label}",
            "",
            "| Time | Transaction | Node | Action | Value | Wait (s) |",
            "|---|---|---|---|---|---:|",
        ])

        timeline = _timeline_rows(case_number, log_rows or [])
        if timeline:
            for event in timeline:
                lines.append(
                    "| " + " | ".join(_report_cell(event.get(key, "")) for key in (
                        "Time", "Transaction", "Node", "Action", "Value", "Wait (s)"
                    )) + " |"
                )
        else:
            lines.append("|  |  |  | _No timestamped recovery events available._ |  |  |")

        lines.extend(["", "Observed values:", "", "| Observation | Value |", "|---|---|"])
        observed_rows: list[dict[str, Any]] = []
        if "write" in case_data:
            write = case_data.get("write", {})
            observed_rows = [
                {"Observation": "Source node", "Value": NODE_LABELS.get(write.get("source_node"), source_label)},
                {"Observation": "Target node", "Value": NODE_LABELS.get(write.get("target_node"), target_label)},
                {"Observation": "Operation", "Value": write.get("operation", "INSERT")},
                {"Observation": "Local transaction", "Value": write.get("local_status", "UNKNOWN")},
                {"Observation": "Replication status", "Value": write.get("replication_status", "UNKNOWN")},
                {"Observation": "Recovery event ID", "Value": write.get("event_id", "")},
                {"Observation": "Recovery transaction ID", "Value": write.get("tx_id", "")},
            ]
            if write.get("replication_error"):
                observed_rows.append({
                    "Observation": "Replication detail",
                    "Value": write.get("replication_error"),
                })
        else:
            recovery = case_data.get("recovery", {})
            observed_rows = [
                {"Observation": "Source node", "Value": NODE_LABELS.get(recovery.get("source_node"), source_label)},
                {"Observation": "Target node", "Value": NODE_LABELS.get(recovery.get("target_node"), target_label)},
                {"Observation": "Pending events found", "Value": recovery.get("found", 0)},
                {"Observation": "Events applied", "Value": recovery.get("applied", 0)},
                {"Observation": "Already received / skipped", "Value": recovery.get("already_received", 0)},
                {"Observation": "Failed events", "Value": len(recovery.get("failed", []) or [])},
            ]
        for observed in observed_rows:
            lines.append(
                f"| {_report_cell(observed['Observation'])} | "
                f"{_report_cell(observed['Value'])} |"
            )

        failed_events = case_data.get("recovery", {}).get("failed", []) or []
        if failed_events:
            lines.extend(["", "Failed event details:", ""])
            failed_rows = []
            for failed in failed_events:
                if isinstance(failed, dict):
                    failed_rows.append({
                        "Event ID": failed.get("event_id", failed.get("event", "")),
                        "Transaction ID": failed.get("trans_id", trans_id),
                        "Error": failed.get("error", failed.get("last_error", "")),
                    })
                else:
                    failed_rows.append({"Event ID": "", "Transaction ID": trans_id, "Error": failed})
            _append_markdown_table(lines, ["Event ID", "Transaction ID", "Error"], failed_rows)

        lines.extend([
            "",
            "Final state:",
            "",
        ])
        final_rows = _build_final_state_rows(case_number, node_rows or [])
        _append_markdown_table(
            lines,
            ["Node", "Status", "trans_id", "account_id", "newdate", "amount", "balance", "Expected"],
            final_rows,
        )

        verdict = _case_verdict(case_number, case_data, node_rows or [])
        lines.extend(["", f"Verdict: **{_report_cell(verdict)}**"])

        if case_data.get("evidence_error"):
            lines.extend(["", f"Evidence warning: {_report_cell(case_data['evidence_error'])}"])

    lines.extend([
        "",
        "## Interpretation",
        "",
        "- Cases 1 and 3 intentionally leave the remote copy behind while the source transaction is committed and its recovery event remains pending.",
        "- Cases 2 and 4 replay the committed pending event to the recovered target node. The target records the same event ID to support idempotent replay.",
        "- A PENDING result in Case 1 or Case 3 is the expected simulated outage state; it is not the same as a failed local commit.",
        "",
        "## Simulation notes",
        "",
        "- Node unavailability is simulated at the application layer; this app does not stop or restart a MySQL server.",
        "- The `Time` column uses `created_time` and `delivered_at` values from `recovery_log`.",
        "- `Wait (s)` is left blank because the recovery log schema does not record wait durations.",
        "- Each case's node state and recovery log are captured immediately after that case, before a later recovery case changes the database.",
    ])
    return "\n".join(lines)


def run_one_case(case_number: int, status: dict) -> None:
    """Execute one case and snapshot its database/log evidence immediately."""
    results = st.session_state.recovery_results
    try:
        with st.spinner(f"Running Recovery Case {case_number} against MySQL..."):
            if case_number == 1:
                result = _capture_case_evidence(run_recovery_case_1(status, engines))
                results[1] = result
                results.pop(2, None)
            elif case_number == 2:
                if 1 not in results:
                    st.error("Run Case 1 before Case 2.")
                    return
                result = _capture_case_evidence(
                    run_recovery_case_2(results[1], status, engines)
                )
                results[2] = result
            elif case_number == 3:
                result = _capture_case_evidence(run_recovery_case_3(status, engines))
                results[3] = result
                results.pop(4, None)
            elif case_number == 4:
                if 3 not in results:
                    st.error("Run Case 3 before Case 4.")
                    return
                result = _capture_case_evidence(
                    run_recovery_case_4(results[3], status, engines)
                )
                results[4] = result
            else:
                raise ValueError(f"Unsupported case number: {case_number}")
    except Exception as error:
        st.error(f"Case {case_number} failed: {error}")


def run_all_cases(status: dict) -> None:
    """Run all four cases and snapshot each result before the next recovery."""
    if not all(node_is_online(status, name) for name in NODE_ORDER):
        st.error("All three nodes must be online to run all four cases.")
        return

    try:
        with st.spinner("Running all four recovery cases against MySQL..."):
            case1 = _capture_case_evidence(run_recovery_case_1(status, engines))
            case2 = _capture_case_evidence(
                run_recovery_case_2(case1, status, engines)
            )
            case3 = _capture_case_evidence(run_recovery_case_3(status, engines))
            case4 = _capture_case_evidence(
                run_recovery_case_4(case3, status, engines)
            )
        st.session_state.recovery_results = {
            1: case1,
            2: case2,
            3: case3,
            4: case4,
        }
    except Exception as error:
        st.error(f"Run All failed: {error}")


# ---------------------------------------------------------------------
# Initialize the application
# ---------------------------------------------------------------------
col_title, col_refresh = st.columns([5, 1])
with col_title:
    st.title("Recovery Simulation")
    st.caption(
        "Demonstrates log-based recovery, pending replication, and node "
        "catch-up across Node 0, Node 1, and Node 2."
    )

try:
    NODES = load_nodes()
    ENGINE_CONFIG = tuple(
        (node_name, tuple(sorted(config.items())))
        for node_name, config in sorted(NODES.items())
    )
    engines = get_engines(ENGINE_CONFIG)
except Exception as error:
    st.error(f"Database configuration error: {error}")
    st.markdown(
        "Create `Recovery Simulation/.streamlit/secrets.toml` with "
        "`[node0]`, `[node1]`, and `[node2]` sections, or use the existing "
        "`Node 0/.streamlit/secrets.toml` file. Each section must define "
        "`host`, `port`, `user`, `password`, and `database`."
    )
    st.stop()

if "recovery_node_status" not in st.session_state:
    with st.spinner("Checking MySQL node connections..."):
        st.session_state.recovery_node_status = check_engine_nodes(engines)

if col_refresh.button("Refresh node status", width="stretch"):
    with st.spinner("Refreshing connections..."):
        st.session_state.recovery_node_status = check_engine_nodes(engines)
    st.rerun()

status = st.session_state.recovery_node_status

st.subheader("Node availability")
status_columns = st.columns(3)
for column, node_name in zip(status_columns, NODE_ORDER):
    online = node_is_online(status, node_name)
    column.metric(
        NODE_LABELS[node_name],
        "ONLINE" if online else "OFFLINE",
        help=NODE_DESCRIPTIONS[node_name],
    )
    if not online and status.get(node_name, {}).get("error"):
        column.caption(str(status[node_name]["error"])[:180])

st.subheader("Recovery scenarios")
scenario_columns = st.columns(4)
for column, case_number in zip(scenario_columns, (1, 2, 3, 4)):
    info = CASE_INFO[case_number]
    with column.container(border=True):
        st.markdown(f"**Case {case_number}: {info['name']}**")
        st.caption(f"{info['source']} → {info['target']}")
        st.write(info["purpose"])

if "recovery_results" not in st.session_state:
    st.session_state.recovery_results = {}

results = st.session_state.recovery_results
case1_ready = 1 in results
case3_ready = 3 in results

st.subheader("Run simulation")
button_columns = st.columns(5)

if button_columns[0].button(
    "Run Case 1",
    width="stretch",
    disabled=not node_is_online(status, "node2"),
    help="Node 2 writes an odd transaction while Node 0 is treated as offline.",
):
    run_one_case(1, status)

case2_enabled = (
    case1_ready
    and node_is_online(status, "node2")
    and node_is_online(status, "node0")
)
if button_columns[1].button(
    "Run Case 2",
    width="stretch",
    disabled=not case2_enabled,
    help="Restore Node 0 and replay pending events from Node 2.",
):
    run_one_case(2, status)

if button_columns[2].button(
    "Run Case 3",
    width="stretch",
    disabled=not node_is_online(status, "node0"),
    help="Node 0 writes an even transaction while Node 1 is treated as offline.",
):
    run_one_case(3, status)

case4_enabled = (
    case3_ready
    and node_is_online(status, "node0")
    and node_is_online(status, "node1")
)
if button_columns[3].button(
    "Run Case 4",
    width="stretch",
    disabled=not case4_enabled,
    help="Restore Node 1 and replay pending events from Node 0.",
):
    run_one_case(4, status)

if button_columns[4].button(
    "Run All",
    type="primary",
    width="stretch",
    disabled=not all(node_is_online(status, name) for name in NODE_ORDER),
):
    run_all_cases(status)

st.caption(
    "Cases 1 and 3 simulate an outage inside the application; they do not "
    "stop a MySQL server. Each run creates a unique high-range test ID. "
    "Test rows and recovery logs are retained in MySQL so the recovery result "
    "can be inspected after the simulation."
)

# ---------------------------------------------------------------------
# Results: same overall presentation flow as Concurrency Simulation
# ---------------------------------------------------------------------
if not results:
    st.info("Run a case to see its recovery log and final node states.")
else:
    ordered_results = [results[key] for key in sorted(results)]
    completed = len(ordered_results)
    pending_writes = sum(
        1
        for item in ordered_results
        if "write" in item
        and item["write"].get("replication_status") == "PENDING"
    )
    recovery_failures = sum(
        len(item.get("recovery", {}).get("failed", []))
        for item in ordered_results
    )

    summary_columns = st.columns(3)
    summary_columns[0].metric("Cases completed", f"{completed}/4")
    summary_columns[1].metric("Pending writes", pending_writes)
    summary_columns[2].metric("Recovery failures", recovery_failures)

    for case_number in (1, 2, 3, 4):
        case_data = results.get(case_number)
        if case_data is None:
            continue
        with st.container(border=True):
            render_case_result(case_data)

    report = format_recovery_report(results)
    download_column, save_column = st.columns(2)
    download_column.download_button(
        "Download recovery report (Markdown)",
        data=report,
        file_name="RECOVERY_REPORT.md",
        mime="text/markdown",
        width="stretch",
    )
    if save_column.button("Save report to file", width="stretch"):
        report_path = ROOT / "RECOVERY_REPORT.md"
        report_path.write_text(report, encoding="utf-8")
        st.success(f"Saved {report_path.name} at the repository root.")

# ---------------------------------------------------------------------
# Recovery log and run history, matching the Concurrency report section
# ---------------------------------------------------------------------
st.divider()
st.subheader("Recovery log")
log_columns = st.columns([1, 1, 2])
selected_log_node = log_columns[0].selectbox(
    "Log source",
    options=NODE_ORDER,
    format_func=lambda node_name: NODE_LABELS[node_name],
)
log_limit = log_columns[1].selectbox(
    "Records",
    options=[10, 25, 50, 100, 200],
    index=2,
)

try:
    log_records = get_recovery_log_records(
        engines,
        selected_log_node,
        limit=log_limit,
    )
    if log_records:
        st.dataframe(
            pd.DataFrame(log_records),
            width="stretch",
            hide_index=True,
        )
    else:
        st.caption(f"No recovery records found on {NODE_LABELS[selected_log_node]}.")
except Exception as error:
    st.error(f"Could not read the recovery log: {error}")

if results:
    st.subheader("Simulation history")
    history_rows = []
    for case_number in (1, 2, 3, 4):
        case_data = results.get(case_number)
        if not case_data:
            continue
        if "write" in case_data:
            outcome = case_data["write"].get("replication_status", "UNKNOWN")
        else:
            recovery = case_data["recovery"]
            outcome = (
                f"{recovery.get('applied', 0)} applied / "
                f"{len(recovery.get('failed', []))} failed"
            )
        history_rows.append({
            "Case": f"Case {case_number}",
            "Transaction ID": case_data["trans_id"],
            "Source": CASE_INFO[case_number]["source"],
            "Target": CASE_INFO[case_number]["target"],
            "Outcome": outcome,
        })
    st.dataframe(
        pd.DataFrame(history_rows),
        width="stretch",
        hide_index=True,
    )

st.caption(
    "Recovery Simulation uses the shared common.simulation engine and case "
    "orchestration helpers. The write path specifically calls "
    "common.recovery.recoverable_replicate_write; the legacy "
    "recoverable_write function is not called. Pending-event catch-up uses "
    "recover_pending_from_source. The recovery_log table must exist on all "
    "three MySQL databases."
)
