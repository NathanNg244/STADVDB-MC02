"""Headless runner for the recovery simulation.

Usage (from the repository root):
    python "Recovery Simulation/run_simulation.py"

Runs Recovery Cases 1-4 in order, writes RECOVERY_REPORT.md at the repository
root, and exits non-zero if a case fails its expected recovery verification.
"""

import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.simulation import (  # noqa: E402
    NODE_LABELS,
    NODE_ORDER,
    build_engines,
    capture_recovery_case_snapshot,
    check_engine_nodes,
    dispose_engines,
    format_recovery_report,
    recovery_case_passed,
    run_recovery_case_1,
    run_recovery_case_2,
    run_recovery_case_3,
    run_recovery_case_4,
)

NODE0_SECRETS = ROOT / "Node 0" / ".streamlit" / "secrets.toml"
RECOVERY_SECRETS = ROOT / "Recovery Simulation" / ".streamlit" / "secrets.toml"


def load_nodes():
    """Load credentials from Node 0 secrets, falling back to Recovery secrets."""
    secrets_path = NODE0_SECRETS if NODE0_SECRETS.exists() else RECOVERY_SECRETS
    if not secrets_path.exists():
        raise FileNotFoundError(
            "Could not find database credentials. Expected either "
            f"{NODE0_SECRETS} or {RECOVERY_SECRETS}."
        )

    with secrets_path.open("rb") as handle:
        data = tomllib.load(handle)

    nodes = {}
    missing = []
    for name in NODE_ORDER:
        node = data.get(name)
        if not isinstance(node, dict):
            missing.append(f"[{name}]")
            continue
        required = ("host", "port", "user", "password", "database")
        absent = [key for key in required if key not in node]
        if absent:
            raise ValueError(
                f"{secrets_path}: [{name}] is missing " + ", ".join(absent)
            )
        nodes[name] = {
            "host": node["host"],
            "port": int(node["port"]),
            "user": node["user"],
            "password": node["password"],
            "database": node["database"],
        }

    if missing:
        raise ValueError(f"{secrets_path} is missing sections: {', '.join(missing)}")
    return nodes


def main() -> int:
    engines = None
    results = {}
    report_path = ROOT / "RECOVERY_REPORT.md"

    try:
        nodes = load_nodes()
        engines = build_engines(nodes)
        status = check_engine_nodes(engines)

        print("Node availability:")
        for name in NODE_ORDER:
            state = "online" if status.get(name, {}).get("online") else "OFFLINE"
            print(f"{NODE_LABELS[name]}: {state}")

        offline = [
            NODE_LABELS[name]
            for name in NODE_ORDER
            if not status.get(name, {}).get("online")
        ]
        if offline:
            print("All three nodes must be online to run all recovery cases.")
            print("Offline: " + ", ".join(offline))
            return 1

        print("\nRunning Recovery Case 1...")
        case1 = capture_recovery_case_snapshot(
            run_recovery_case_1(status, engines), engines
        )
        results[1] = case1

        print("Running Recovery Case 2...")
        case2 = capture_recovery_case_snapshot(
            run_recovery_case_2(case1, status, engines), engines
        )
        results[2] = case2

        print("Running Recovery Case 3...")
        case3 = capture_recovery_case_snapshot(
            run_recovery_case_3(status, engines), engines
        )
        results[3] = case3

        print("Running Recovery Case 4...")
        case4 = capture_recovery_case_snapshot(
            run_recovery_case_4(case3, status, engines), engines
        )
        results[4] = case4

        report = format_recovery_report(results, engines)
        print("\n" + report)
        report_path.write_text(report, encoding="utf-8")
        print(f"\nReport written to {report_path}")

        failed_cases = [
            number
            for number, case_data in results.items()
            if not recovery_case_passed(case_data, engines)
        ]
        if failed_cases:
            print("Cases failed verification: " + ", ".join(map(str, failed_cases)))
            return 1

        return 0

    except Exception as error:
        print(f"Recovery simulation failed: {error}")
        if results and engines is not None:
            try:
                report = format_recovery_report(results, engines)
                report_path.write_text(report, encoding="utf-8")
                print(f"Partial report written to {report_path}")
            except Exception as report_error:
                print(f"Could not write partial report: {report_error}")
        return 1

    finally:
        if engines is not None:
            dispose_engines(engines)

if __name__ == "__main__":
    raise SystemExit(main())
