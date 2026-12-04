"""Headless runner for the concurrency simulation.

Usage (from the repository root):

    python "Concurrency Simulation/run_simulation.py"

Writes ``CONCURRENCY_REPORT.md`` at the repository root and exits non-zero if
any case is inconsistent.
"""

import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from common.simulation import (  # noqa: E402
    NODE_ORDER,
    check_nodes,
    format_report,
    run_all,
)

SECRETS_PATH = ROOT / "Node 0" / ".streamlit" / "secrets.toml"


def load_nodes():
    with SECRETS_PATH.open("rb") as handle:
        data = tomllib.load(handle)

    nodes = {}
    for name in NODE_ORDER:
        node = data[name]
        nodes[name] = {
            "host": node["host"],
            "port": int(node["port"]),
            "user": node["user"],
            "password": node["password"],
            "database": node["database"],
        }
    return nodes


def main():
    nodes = load_nodes()
    status = check_nodes(nodes)

    for name in NODE_ORDER:
        state = "online" if status[name]["online"] else "OFFLINE"
        print(f"{name}: {state}")

    if not status["node0"]["online"] or not status["node1"]["online"]:
        print("Node 0 and Node 1 must be online to run the simulation.")
        return 1

    results = run_all(nodes)
    report = format_report(results)
    print()
    print(report)

    report_path = ROOT / "CONCURRENCY_REPORT.md"
    report_path.write_text(report, encoding="utf-8")
    print()
    print(f"Report written to {report_path}")

    return 0 if all(result["consistent"] for result in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
