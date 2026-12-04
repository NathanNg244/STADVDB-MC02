"""Standalone concurrency and consistency simulation app.

Run from the repository root:

    streamlit run "Concurrency Simulation/app.py" --server.port 8502
"""

import sys
import tomllib
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from common.simulation import (  # noqa: E402
    HIGHLIGHT_LABELS,
    NODE_ORDER,
    SIM_TRANS_ID,
    check_nodes,
    format_report,
    run_all,
    run_case_1,
    run_case_2,
    run_case_3,
)

st.set_page_config(page_title="Concurrency Simulation", layout="wide")

NODE_LABELS = {"node0": "Node 0", "node1": "Node 1", "node2": "Node 2"}

LOCAL_SECRETS = Path(__file__).resolve().parent / ".streamlit" / "secrets.toml"
FALLBACK_SECRETS = ROOT / "Node 0" / ".streamlit" / "secrets.toml"


@st.cache_data(show_spinner=False)
def load_nodes():
    path = LOCAL_SECRETS if LOCAL_SECRETS.exists() else FALLBACK_SECRETS
    with path.open("rb") as handle:
        data = tomllib.load(handle)

    nodes = {}
    for name in NODE_ORDER:
        node = data.get(name)
        if node is None:
            continue
        nodes[name] = {
            "host": node["host"],
            "port": int(node["port"]),
            "user": node["user"],
            "password": node["password"],
            "database": node["database"],
        }
    return nodes


NODES = load_nodes()
status = check_nodes(NODES) if len(NODES) == 3 else {}

st.title("Concurrency and Consistency Simulation")
st.caption(
    "Runs real concurrent transactions against the three nodes and checks "
    "that they leave every node in a consistent state."
)

status_columns = st.columns(3)
for column, name in zip(status_columns, NODE_ORDER):
    online = status.get(name, {}).get("online", False)
    column.metric(NODE_LABELS[name], "Online" if online else "Offline")

node0_online = status.get("node0", {}).get("online", False)
node1_online = status.get("node1", {}).get("online", False)

if not (node0_online and node1_online):
    st.error(
        "Node 0 and Node 1 must be online: Node 0 is the lock coordinator "
        "and Node 1 owns the temporary test row."
    )
    st.stop()

if "sim_results" not in st.session_state:
    st.session_state["sim_results"] = {}


def run_and_store(case):
    try:
        with st.spinner(f"Running Case {case}..."):
            if case == 1:
                result = run_case_1(NODES)
            elif case == 2:
                result = run_case_2(NODES)
            else:
                result = run_case_3(NODES)
    except Exception as e:
        st.error(f"Case {case} failed: {e}")
        return
    st.session_state["sim_results"][case] = result


button_columns = st.columns(4)
if button_columns[0].button("Run Case 1", width="stretch"):
    run_and_store(1)
if button_columns[1].button("Run Case 2", width="stretch"):
    run_and_store(2)
if button_columns[2].button("Run Case 3", width="stretch"):
    run_and_store(3)
if button_columns[3].button("Run All", width="stretch"):
    try:
        with st.spinner("Running all three cases..."):
            st.session_state["sim_results"] = {
                result["case"]: result for result in run_all(NODES)
            }
    except Exception as e:
        st.error(f"Run All failed: {e}")

st.caption(
    f"Temporary test row: trans_id = {SIM_TRANS_ID} (even, owned by Node 1). "
    "It is seeded before each case and deleted afterwards."
)

results = st.session_state["sim_results"]

if not results:
    st.info("Run a case to see its transaction log and consistency verdict.")
else:
    for case in (1, 2, 3):
        result = results.get(case)
        if result is None:
            continue

        with st.container(border=True):
            st.subheader(result["title"])
            st.caption(f"Isolation level: {result['isolation']}")
            st.write(result["description"])

            highlights = result.get("highlights") or {}
            if highlights:
                st.markdown("**Observed values**")
                st.dataframe(
                    pd.DataFrame([
                        {
                            "Observation": HIGHLIGHT_LABELS.get(key, key),
                            "Balance": value,
                        }
                        for key, value in highlights.items()
                    ]),
                    width="stretch",
                    hide_index=True
                )

            st.markdown("**Transaction log**")
            st.dataframe(
                pd.DataFrame(result["logs"]),
                width="stretch",
                hide_index=True
            )

            st.markdown("**Final state**")
            st.dataframe(
                pd.DataFrame([
                    {
                        "Node": NODE_LABELS[name],
                        "Balance": result["final"].get(name),
                        "Expected": result["expected"].get(name),
                    }
                    for name in NODE_ORDER
                ]),
                width="stretch",
                hide_index=True
            )

            if result["consistent"]:
                st.success(
                    "CONSISTENT - the nodes agree on the expected final value."
                )
            else:
                st.error(
                    "INCONSISTENT - the nodes do not match the expected value."
                )

            for note in result.get("notes", []):
                st.info(note)
            for error in result.get("errors", []):
                st.error(error)

    report = format_report(
        [results[case] for case in (1, 2, 3) if case in results]
    )

    download_column, save_column = st.columns(2)
    download_column.download_button(
        "Download report",
        data=report,
        file_name="CONCURRENCY_REPORT.md",
        mime="text/markdown",
        width="stretch",
    )
    if save_column.button("Save report to file", width="stretch"):
        report_path = ROOT / "CONCURRENCY_REPORT.md"
        report_path.write_text(report, encoding="utf-8")
        st.success(f"Saved {report_path.name} at the repository root.")
