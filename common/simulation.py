"""Shared simulation logic for Concurrency Simulation and Recovery Simulation.

This module contains two clearly separated simulation sections:

1. CONCURRENCY SIMULATION — the original concurrent transaction experiments.
2. RECOVERY SIMULATION — recovery-log writes and pending-replication replay.

Shared database helpers are kept above both sections. The module deliberately
contains no Streamlit UI code; the two Streamlit apps call these functions.
"""

import secrets
import threading
import time
from datetime import date, datetime

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from .replication import NODE_LABELS, replicate_write


# =====================================================================
# SHARED NODE CONFIGURATION
# =====================================================================
NODE_ORDER = ["node0", "node1", "node2"]


# =====================================================================
# CONCURRENCY SIMULATION CONFIGURATION
# =====================================================================
SIM_TRANS_ID = 9900000          # even -> owned by Node 1
BASELINE_BALANCE = 1000.0
CASE2_BALANCE = 1100.0
CASE3_EXPECTED = 1250.0

HIGHLIGHT_LABELS = {
    "reader_node0": "Reader on Node 0",
    "reader_node1": "Reader on Node 1",
    "reader_during_write": "Reader on Node 0 (during write)",
    "reader_after_wait": "Reader on Node 1 (after wait)",
}


# =====================================================================
# COMMON CONFIGURATION AND DATABASE HELPERS
# =====================================================================
def build_engines(nodes, isolation_level=None):
    """Build one SQLAlchemy engine per node, optionally with an isolation level."""
    engines = {}
    for name in NODE_ORDER:
        cfg = nodes[name]
        url = URL.create(
            drivername="mysql+pymysql",
            username=cfg["user"],
            password=cfg["password"],
            host=cfg["host"],
            port=int(cfg["port"]),
            database=cfg["database"],
        )
        kwargs = {
            "pool_pre_ping": True,
            "pool_size": 10,
            "max_overflow": 20,
            "pool_timeout": 30,
            "connect_args": {"connect_timeout": 5},
        }
        if isolation_level:
            kwargs["isolation_level"] = isolation_level
        engines[name] = create_engine(url, **kwargs)
    return engines


def dispose_engines(engines):
    for engine in engines.values():
        engine.dispose()


def check_nodes(nodes):
    """Ping every node. Returns ``{name: {"online": bool, ...}}``."""
    status = {}
    engines = build_engines(nodes)
    try:
        for name in NODE_ORDER:
            try:
                with engines[name].connect() as connection:
                    connection.execute(text("SELECT 1"))
                status[name] = {"online": True}
            except Exception as e:
                status[name] = {"online": False, "error": str(e)}
    finally:
        dispose_engines(engines)
    return status


# =====================================================================
# CONCURRENCY SIMULATION
# =====================================================================
# The functions below preserve the original concurrency experiment logic.
# They are used by Concurrency Simulation/app.py and the CLI report runner.


def _log(logs, transaction, node, action, value="", wait=None):
    logs.append({
        "Time": datetime.now().strftime("%H:%M:%S.%f")[:-3],
        "Transaction": transaction,
        "Node": NODE_LABELS.get(node, node),
        "Action": action,
        "Value": "" if value is None else str(value),
        "Wait (s)": "" if wait is None else f"{wait:.2f}",
    })


def _fetch_balance(engine, trans_id):
    with engine.connect() as connection:
        row = connection.execute(
            text(
                "SELECT balance FROM `transaction` "
                "WHERE trans_id = :trans_id"
            ),
            {"trans_id": int(trans_id)},
        ).fetchone()
    return None if row is None else float(row[0])


def _safe_balance(engine, trans_id):
    try:
        return _fetch_balance(engine, trans_id)
    except Exception:
        return None


def _delete_row(engines, trans_id):
    """Delete the temporary row from every reachable node."""
    errors = []
    for name, engine in engines.items():
        try:
            with engine.begin() as connection:
                connection.execute(
                    text(
                        "DELETE FROM `transaction` "
                        "WHERE trans_id = :trans_id"
                    ),
                    {"trans_id": int(trans_id)},
                )
        except Exception as e:
            errors.append(f"{NODE_LABELS[name]}: {e}")
    return errors


def _seed_row(engines, status, trans_id, balance):
    _delete_row(engines, trans_id)
    replicate_write(
        trans_id,
        """
            INSERT INTO `transaction`
                (trans_id, account_id, newdate, amount, balance)
            VALUES
                (:trans_id, :account_id, :newdate, :amount, :balance)
        """,
        {
            "trans_id": int(trans_id),
            "account_id": 1,
            "newdate": datetime.now().date(),
            "amount": float(balance),
            "balance": float(balance),
        },
        status,
        engines,
    )


def _final_state(engines, trans_id):
    return {
        "node0": _safe_balance(engines["node0"], trans_id),
        "node1": _safe_balance(engines["node1"], trans_id),
        "node2": _safe_balance(engines["node2"], trans_id),
    }


def _is_consistent(final, expected):
    for name, expected_value in expected.items():
        actual = final.get(name)
        if actual is None or abs(float(actual) - float(expected_value)) > 1e-9:
            return False
    return True


def _status_all_online():
    return {name: {"online": True} for name in NODE_ORDER}


def _acquire_lock(engine, trans_id, timeout=10):
    """Acquire the same app-level advisory lock used by the main app."""
    connection = engine.connect()
    started = time.perf_counter()
    acquired = connection.execute(
        text("SELECT GET_LOCK(:lock_name, :timeout)"),
        {"lock_name": f"txn_{int(trans_id)}", "timeout": int(timeout)},
    ).scalar()
    connection.commit()
    waited = time.perf_counter() - started

    if acquired != 1:
        connection.close()
        raise RuntimeError(
            "Timed out waiting for the transaction lock; another operation "
            "is still running."
        )
    return connection, waited


def _release_lock(connection, trans_id):
    try:
        connection.execute(
            text("SELECT RELEASE_LOCK(:lock_name)"),
            {"lock_name": f"txn_{int(trans_id)}"},
        )
        connection.commit()
    finally:
        connection.close()


# ---------------------------------------------------------------------
# Case 1: concurrent readers
# ---------------------------------------------------------------------
def run_case_1(nodes, trans_id=SIM_TRANS_ID):
    engines = build_engines(nodes, "REPEATABLE READ")
    status = _status_all_online()
    logs = []
    errors = []
    observed = {}
    barrier = threading.Barrier(2)

    def reader(label, node, key):
        try:
            with engines[node].connect() as connection:
                with connection.begin():
                    barrier.wait(timeout=10)

                    first = connection.execute(
                        text(
                            "SELECT balance FROM `transaction` "
                            "WHERE trans_id = :trans_id"
                        ),
                        {"trans_id": int(trans_id)},
                    ).scalar()
                    observed[key] = None if first is None else float(first)
                    _log(logs, label, node, "SELECT balance", first)

                    time.sleep(0.2)
                    second = connection.execute(
                        text(
                            "SELECT balance FROM `transaction` "
                            "WHERE trans_id = :trans_id"
                        ),
                        {"trans_id": int(trans_id)},
                    ).scalar()
                    _log(logs, label, node, "SELECT balance (again)", second)
        except Exception as e:
            errors.append(f"{label}: {e}")

    try:
        _seed_row(engines, status, trans_id, BASELINE_BALANCE)

        threads = [
            threading.Thread(
                target=reader,
                args=("Transaction A (reader)", "node0", "reader_node0"),
            ),
            threading.Thread(
                target=reader,
                args=("Transaction B (reader)", "node1", "reader_node1"),
            ),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)

        final = _final_state(engines, trans_id)
        expected = {"node0": BASELINE_BALANCE, "node1": BASELINE_BALANCE}

        return {
            "case": 1,
            "title": "Case 1 - Concurrent transactions reading the same item",
            "isolation": "REPEATABLE READ",
            "description": (
                "Two read-only transactions on Node 0 and Node 1 start "
                "together and each read the same transaction twice. "
                "REPEATABLE READ gives each transaction one stable snapshot, "
                "so both reads return the same value and nothing changes."
            ),
            "logs": logs,
            "highlights": observed,
            "final": final,
            "expected": expected,
            "consistent": _is_consistent(final, expected),
            "errors": errors,
            "notes": [],
        }
    finally:
        _delete_row(engines, trans_id)
        dispose_engines(engines)


# ---------------------------------------------------------------------
# Case 2: one writer + concurrent readers
# ---------------------------------------------------------------------
def run_case_2(nodes, trans_id=SIM_TRANS_ID):
    engines = build_engines(nodes, "REPEATABLE READ")
    status = _status_all_online()
    logs = []
    errors = []
    observed = {}
    node0_updated = threading.Event()
    reader_a_done = threading.Event()

    def writer():
        lock_conn = None
        try:
            lock_conn, waited = _acquire_lock(engines["node0"], trans_id)
            _log(
                logs, "Transaction W (writer)", "node0",
                "GET_LOCK", "acquired", waited
            )

            with engines["node0"].connect() as connection:
                with connection.begin():
                    row = connection.execute(
                        text(
                            "SELECT balance FROM `transaction` "
                            "WHERE trans_id = :trans_id FOR UPDATE"
                        ),
                        {"trans_id": int(trans_id)},
                    ).fetchone()
                    before = None if row is None else float(row[0])
                    _log(
                        logs, "Transaction W (writer)", "node0",
                        "SELECT ... FOR UPDATE", before
                    )

                    connection.execute(
                        text(
                            "UPDATE `transaction` SET balance = :balance "
                            "WHERE trans_id = :trans_id"
                        ),
                        {
                            "balance": CASE2_BALANCE,
                            "trans_id": int(trans_id),
                        },
                    )
                    _log(
                        logs, "Transaction W (writer)", "node0",
                        "UPDATE balance", CASE2_BALANCE
                    )

                    node0_updated.set()
                    reader_a_done.wait(timeout=5)
                # Node 0 commits here.

            _log(
                logs, "Transaction W (writer)", "node0",
                "COMMIT", CASE2_BALANCE
            )

            with engines["node1"].begin() as fragment:
                fragment.execute(
                    text(
                        "UPDATE `transaction` SET balance = :balance "
                        "WHERE trans_id = :trans_id"
                    ),
                    {
                        "balance": CASE2_BALANCE,
                        "trans_id": int(trans_id),
                    },
                )
            _log(
                logs, "Transaction W (writer)", "node1",
                "UPDATE balance", CASE2_BALANCE
            )
        except Exception as e:
            errors.append(f"Writer: {e}")
            node0_updated.set()
            reader_a_done.set()
        finally:
            if lock_conn is not None:
                _log(
                    logs, "Transaction W (writer)", "node0",
                    "RELEASE_LOCK"
                )
                _release_lock(lock_conn, trans_id)

    def reader_a():
        try:
            if not node0_updated.wait(timeout=10):
                raise RuntimeError("Writer never reached the Node 0 update.")
            with engines["node0"].connect() as connection:
                with connection.begin():
                    value = connection.execute(
                        text(
                            "SELECT balance FROM `transaction` "
                            "WHERE trans_id = :trans_id"
                        ),
                        {"trans_id": int(trans_id)},
                    ).scalar()
            observed["reader_during_write"] = (
                None if value is None else float(value)
            )
            _log(
                logs, "Transaction R1 (reader)", "node0",
                "SELECT balance", value
            )
        except Exception as e:
            errors.append(f"Reader 1: {e}")
        finally:
            reader_a_done.set()

    def reader_b():
        lock_conn = None
        try:
            if not node0_updated.wait(timeout=10):
                raise RuntimeError("Writer never reached the Node 0 update.")

            lock_conn, waited = _acquire_lock(engines["node0"], trans_id)
            _log(
                logs, "Transaction R2 (reader)", "node0",
                "GET_LOCK", "acquired", waited
            )

            with engines["node1"].connect() as connection:
                with connection.begin():
                    value = connection.execute(
                        text(
                            "SELECT balance FROM `transaction` "
                            "WHERE trans_id = :trans_id"
                        ),
                        {"trans_id": int(trans_id)},
                    ).scalar()
            observed["reader_after_wait"] = (
                None if value is None else float(value)
            )
            _log(
                logs, "Transaction R2 (reader)", "node1",
                "SELECT balance", value
            )
        except Exception as e:
            errors.append(f"Reader 2: {e}")
        finally:
            if lock_conn is not None:
                _log(
                    logs, "Transaction R2 (reader)", "node0",
                    "RELEASE_LOCK"
                )
                _release_lock(lock_conn, trans_id)

    try:
        _seed_row(engines, status, trans_id, BASELINE_BALANCE)

        threads = [
            threading.Thread(target=writer),
            threading.Thread(target=reader_a),
            threading.Thread(target=reader_b),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)

        final = _final_state(engines, trans_id)
        expected = {"node0": CASE2_BALANCE, "node1": CASE2_BALANCE}

        return {
            "case": 2,
            "title": "Case 2 - Writer updating while other transactions read",
            "isolation": "REPEATABLE READ",
            "description": (
                "The writer updates the row on Node 0 to 1100 and then "
                "replicates it to Node 1. Reader 1 reads Node 0 while the "
                "write is uncommitted and sees the old value (1000). Reader 2 "
                "waits on the app-level lock, then reads Node 1 and sees the "
                "new value (1100). Neither reader sees a dirty or partial "
                "value."
            ),
            "logs": logs,
            "highlights": observed,
            "final": final,
            "expected": expected,
            "consistent": _is_consistent(final, expected),
            "errors": errors,
            "notes": [],
        }
    finally:
        _delete_row(engines, trans_id)
        dispose_engines(engines)


# ---------------------------------------------------------------------
# Case 3: concurrent writers, SERIALIZABLE
# ---------------------------------------------------------------------
def run_case_3(nodes, trans_id=SIM_TRANS_ID):
    engines = build_engines(nodes, "SERIALIZABLE")
    status = _status_all_online()
    logs = []
    errors = []
    notes = []
    start = threading.Barrier(2)

    def writer(label, delta):
        start.wait(timeout=10)
        for attempt in (1, 2):
            lock_conn = None
            try:
                lock_conn, waited = _acquire_lock(
                    engines["node0"], trans_id
                )
                _log(
                    logs, label, "node0", "GET_LOCK", "acquired", waited
                )

                with engines["node0"].connect() as connection:
                    with connection.begin():
                        row = connection.execute(
                            text(
                                "SELECT balance FROM `transaction` "
                                "WHERE trans_id = :trans_id FOR UPDATE"
                            ),
                            {"trans_id": int(trans_id)},
                        ).fetchone()
                        current = 0.0 if row is None else float(row[0])
                        _log(
                            logs, label, "node0",
                            "SELECT ... FOR UPDATE", current
                        )

                        time.sleep(0.2)
                        new_balance = current + float(delta)
                        connection.execute(
                            text(
                                "UPDATE `transaction` SET balance = :balance "
                                "WHERE trans_id = :trans_id"
                            ),
                            {
                                "balance": new_balance,
                                "trans_id": int(trans_id),
                            },
                        )
                        _log(
                            logs, label, "node0",
                            "UPDATE balance", new_balance
                        )
                    # Node 0 commits here.

                _log(logs, label, "node0", "COMMIT", new_balance)

                with engines["node1"].begin() as fragment:
                    fragment.execute(
                        text(
                            "UPDATE `transaction` SET balance = :balance "
                            "WHERE trans_id = :trans_id"
                        ),
                        {
                            "balance": new_balance,
                            "trans_id": int(trans_id),
                        },
                    )
                _log(
                    logs, label, "node1",
                    "UPDATE balance", new_balance
                )
                return
            except Exception as e:
                message = str(e)
                retryable = (
                    "1213" in message
                    or "1205" in message
                    or "Deadlock" in message
                    or "Lock wait" in message
                )
                if attempt == 1 and retryable:
                    notes.append(
                        f"{label}: deadlock/lock wait detected, retried once."
                    )
                    time.sleep(0.1)
                    continue
                errors.append(f"{label}: {message}")
                return
            finally:
                if lock_conn is not None:
                    _log(logs, label, "node0", "RELEASE_LOCK")
                    _release_lock(lock_conn, trans_id)

    try:
        _seed_row(engines, status, trans_id, BASELINE_BALANCE)

        threads = [
            threading.Thread(
                target=writer,
                args=("Transaction A (+150)", 150.0),
            ),
            threading.Thread(
                target=writer,
                args=("Transaction B (+100)", 100.0),
            ),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)

        final = _final_state(engines, trans_id)
        expected = {"node0": CASE3_EXPECTED, "node1": CASE3_EXPECTED}

        return {
            "case": 3,
            "title": "Case 3 - Concurrent writers updating the same item",
            "isolation": "SERIALIZABLE",
            "description": (
                "Two writers add 150 and 100 to the same row at the same "
                "time. Both sessions use SERIALIZABLE and the app-level lock "
                "serializes the cross-node writes. The second writer reads "
                "the value committed by the first, so no update is lost and "
                "the final balance is 1250 on both nodes."
            ),
            "logs": logs,
            "highlights": {},
            "final": final,
            "expected": expected,
            "consistent": _is_consistent(final, expected),
            "errors": errors,
            "notes": notes,
        }
    finally:
        _delete_row(engines, trans_id)
        dispose_engines(engines)


def run_all(nodes):
    return [
        run_case_1(nodes),
        run_case_2(nodes),
        run_case_3(nodes),
    ]


# ---------------------------------------------------------------------
# Report writer
# ---------------------------------------------------------------------
def _cell(value):
    if value is None or value == "":
        return ""
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value).replace("|", "\\|")


def format_report(results):
    lines = [
        "# Concurrency and Consistency Report",
        "",
        f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        "",
        "Temporary transaction used for every case: "
        f"`trans_id = {SIM_TRANS_ID}` (even ID, owned by Node 1). "
        "The row is seeded before each case and deleted afterwards.",
        "",
        "## Isolation levels",
        "",
        "| Case | Isolation level |",
        "|---|---|",
    ]
    for result in results:
        lines.append(
            f"| Case {result['case']} | {result['isolation']} |"
        )

    for result in results:
        lines.extend([
            "",
            f"## {result['title']}",
            "",
            result["description"],
            "",
            f"Isolation level: `{result['isolation']}`",
            "",
            "| Time | Transaction | Node | Action | Value | Wait (s) |",
            "|---|---|---|---|---|---|",
        ])
        for log in result["logs"]:
            lines.append(
                "| {Time} | {Transaction} | {Node} | {Action} | {Value} | "
                "{Wait (s)} |".format(
                    **{key: _cell(value) for key, value in log.items()}
                )
            )

        highlights = result.get("highlights") or {}
        if highlights:
            lines.extend([
                "",
                "Observed values:",
                "",
                "| Observation | Balance |",
                "|---|---|",
            ])
            labels = HIGHLIGHT_LABELS
            for key, value in highlights.items():
                lines.append(
                    f"| {labels.get(key, key)} | {_cell(value)} |"
                )

        lines.extend([
            "",
            "Final state:",
            "",
            "| Node | Balance | Expected |",
            "|---|---|---|",
        ])
        for name in ("node0", "node1", "node2"):
            expected = result["expected"].get(name, "")
            lines.append(
                f"| {NODE_LABELS[name]} | "
                f"{_cell(result['final'].get(name))} | "
                f"{_cell(expected)} |"
            )

        verdict = "CONSISTENT" if result["consistent"] else "INCONSISTENT"
        lines.extend([
            "",
            f"Verdict: **{verdict}**",
        ])

        for note in result.get("notes", []):
            lines.append(f"- Note: {note}")
        for error in result.get("errors", []):
            lines.append(f"- Error: {error}")
        lines.append("")

    return "\n".join(lines)


# =====================================================================
# RECOVERY SIMULATION
# =====================================================================
# Recovery orchestration lives in this same module so both Streamlit apps use
# one node order and one SQLAlchemy engine factory. The actual write-ahead log,
# local commit, replica application, and pending-event replay remain in
# common.recovery.
#
# IMPORTANT: only the post-recovery API recoverable_replicate_write is imported
# and called below. The legacy recoverable_write function is intentionally not
# imported or used by this simulation.

RECOVERY_TEST_ID_BASE = 98_000_000
RECOVERY_TEST_ID_RANGE = 900_000


def check_engine_nodes(engines):
    """Check connectivity using already-created engines.

    ``check_nodes`` above is retained for the existing concurrency app. This
    helper lets the recovery app reuse its cached engines instead of creating
    a second temporary set of SQLAlchemy engines for every status refresh.
    """
    status = {}
    for name in NODE_ORDER:
        try:
            with engines[name].connect() as connection:
                connection.execute(text("SELECT 1"))
            status[name] = {"online": True}
        except Exception as error:
            status[name] = {"online": False, "error": str(error)}
    return status


def _recovery_api():
    """Import the current recovery API only when a recovery case is run.

    The recovery-log APIs come from common.recovery. The post-recovery write
    implementation is defined in common.replication. Lazy imports preserve
    the existing Concurrency Simulation's ability to run independently.
    """
    from common.recovery import (
        RecoveryError,
        get_recovery_log,
        recover_pending_from_source,
    )
    from common.replication import (
        owner_for,
        recoverable_replicate_write,
        transaction_lock,
    )

    return {
        "RecoveryError": RecoveryError,
        "get_recovery_log": get_recovery_log,
        "recover_pending_from_source": recover_pending_from_source,
        "recoverable_replicate_write": recoverable_replicate_write,
        "owner_for": owner_for,
        "transaction_lock": transaction_lock,
    }


def _recovery_status_copy(actual_status):
    return {
        name: dict(actual_status.get(name, {"online": False}))
        for name in NODE_ORDER
    }


def _next_recovery_test_id(engines, status, parity):
    """Choose an unused high-range ID with the requested parity.

    Only nodes currently reachable are checked. The ID is randomized to avoid
    colliding with a previous run; the high range is reserved for simulations.
    """
    for _ in range(150):
        candidate = (
            RECOVERY_TEST_ID_BASE
            + secrets.randbelow(RECOVERY_TEST_ID_RANGE) * 2
            + int(parity)
        )
        collision = False
        for node_name in NODE_ORDER:
            if not status.get(node_name, {}).get("online"):
                continue
            try:
                with engines[node_name].connect() as connection:
                    exists = connection.execute(
                        text("""
                            SELECT 1
                            FROM `transaction`
                            WHERE trans_id = :trans_id
                            LIMIT 1
                        """),
                        {"trans_id": candidate},
                    ).first()
                if exists:
                    collision = True
                    break
            except Exception as error:
                raise RuntimeError(
                    f"Could not verify the recovery test ID on {NODE_LABELS[node_name]}: {error}"
                ) from error
        if not collision:
            return candidate
    raise RuntimeError(
        "Could not allocate an unused recovery test transaction ID."
    )


def _make_recovery_test_row(trans_id):
    return {
        "trans_id": int(trans_id),
        "account_id": 1,
        "newdate": date.today().isoformat(),
        "amount": "100.00",
        "balance": "1000.00",
    }


def _run_recovery_write(trans_id, simulated_outage, actual_status, engines):
    api = _recovery_api()
    simulated_status = _recovery_status_copy(actual_status)
    simulated_status[simulated_outage]["online"] = False

    owner = api["owner_for"](trans_id)
    source_node = owner if simulated_outage == "node0" else "node0"
    target_node = "node0" if source_node == owner else owner

    # Hold one advisory lock for the entire log + local commit + replication
    # attempt. recoverable_replicate_write must not acquire it a second time.
    with api["transaction_lock"](trans_id, simulated_status, engines):
        write_result = api["recoverable_replicate_write"](
            trans_id,
            "INSERT",
            simulated_status,
            engines,
            new_row=_make_recovery_test_row(trans_id),
        )

    write_result["expected_source"] = source_node
    write_result["expected_target"] = target_node
    return write_result


def run_recovery_case_1(actual_status, engines):
    """Case 1: Node 2 commits an odd row while Node 0 is logically offline."""
    if not actual_status.get("node2", {}).get("online"):
        raise RuntimeError("Node 2 must be online to run Recovery Case 1.")

    trans_id = _next_recovery_test_id(engines, actual_status, parity=1)
    owner = _recovery_api()["owner_for"](trans_id)
    write_result = _run_recovery_write(
        trans_id, "node0", actual_status, engines
    )
    return {
        "case": 1,
        "title": "Fragment-to-central replication failure",
        "description": (
            "Node 0 is treated as unavailable. Node 2 commits the odd-ID "
            "transaction locally and keeps the replication event pending "
            "for Node 0."
        ),
        "trans_id": trans_id,
        "owner": owner,
        "write": write_result,
    }


def run_recovery_case_2(case1, actual_status, engines):
    """Case 2: Node 0 returns and replays Node 2's pending write event."""
    api = _recovery_api()
    owner = case1["owner"]
    if not actual_status.get("node0", {}).get("online"):
        raise api["RecoveryError"]("Node 0 must be online before Case 2.")
    if not actual_status.get(owner, {}).get("online"):
        raise api["RecoveryError"](
            f"{NODE_LABELS[owner]} must be online before Case 2."
        )

    recovery_result = api["recover_pending_from_source"](
        source_node=owner,
        target_node="node0",
        engines=engines,
        limit=500,
    )
    return {
        "case": 2,
        "title": "Central node recovery and catch-up",
        "description": (
            "Node 0 is available again. The recovery process reads committed "
            "pending events from the fragment's recovery_log and applies "
            "them to Node 0."
        ),
        "trans_id": case1["trans_id"],
        "owner": owner,
        "recovery": recovery_result,
    }


def run_recovery_case_3(actual_status, engines):
    """Case 3: Node 0 commits an even row while Node 1 is logically offline."""
    if not actual_status.get("node0", {}).get("online"):
        raise RuntimeError("Node 0 must be online to run Recovery Case 3.")

    trans_id = _next_recovery_test_id(engines, actual_status, parity=0)
    owner = _recovery_api()["owner_for"](trans_id)
    write_result = _run_recovery_write(
        trans_id, owner, actual_status, engines
    )
    return {
        "case": 3,
        "title": "Central-to-fragment replication failure",
        "description": (
            "Node 1 is treated as unavailable. Node 0 commits the even-ID "
            "transaction locally and leaves its replication event pending "
            "for Node 1."
        ),
        "trans_id": trans_id,
        "owner": owner,
        "write": write_result,
    }


def run_recovery_case_4(case3, actual_status, engines):
    """Case 4: Node 1 returns and replays Node 0's pending write event."""
    api = _recovery_api()
    owner = case3["owner"]
    if not actual_status.get("node0", {}).get("online"):
        raise api["RecoveryError"]("Node 0 must be online before Case 4.")
    if not actual_status.get(owner, {}).get("online"):
        raise api["RecoveryError"](
            f"{NODE_LABELS[owner]} must be online before Case 4."
        )

    recovery_result = api["recover_pending_from_source"](
        source_node="node0",
        target_node=owner,
        engines=engines,
        limit=500,
    )
    return {
        "case": 4,
        "title": "Fragment node recovery and catch-up",
        "description": (
            "Node 1 is available again. It receives the committed pending "
            "event from Node 0 and records the event ID so the same event "
            "cannot be applied twice."
        ),
        "trans_id": case3["trans_id"],
        "owner": owner,
        "recovery": recovery_result,
    }


def read_recovery_test_row(engines, trans_id):
    """Read the simulated transaction from all nodes for the result tables."""
    rows = []
    for node_name in NODE_ORDER:
        record = {
            "Node": NODE_LABELS[node_name],
            "Status": "Unavailable",
            "trans_id": int(trans_id),
            "account_id": None,
            "newdate": None,
            "amount": None,
            "balance": None,
        }
        try:
            with engines[node_name].connect() as connection:
                row = connection.execute(text("""
                    SELECT trans_id, account_id, newdate, amount, balance
                    FROM `transaction`
                    WHERE trans_id = :trans_id
                """), {"trans_id": int(trans_id)}).mappings().first()
            if row is not None:
                record.update(dict(row))
                record["Status"] = "Present"
            else:
                record["Status"] = "No row"
        except Exception as error:
            record["Status"] = f"Unavailable: {error}"
        rows.append(record)
    return rows


def get_recovery_log_records(engines, node_name, limit=200):
    """Read the latest recovery log entries from one node."""
    api = _recovery_api()
    return api["get_recovery_log"](engines[node_name], limit=limit)


def get_recovery_logs_for_transaction(engines, trans_id):
    """Collect START/WRITE/COMMIT log rows for one test transaction."""
    records = []
    for node_name in NODE_ORDER:
        try:
            with engines[node_name].connect() as connection:
                rows = connection.execute(text("""
                    SELECT
                        log_id, tx_id, node_id, log_type, event_id,
                        operation, trans_id, target_node, replication_status,
                        attempts, last_error, created_time, delivered_at
                    FROM recovery_log
                    WHERE trans_id = :trans_id
                       OR tx_id IN (
                           SELECT tx_id
                           FROM recovery_log
                           WHERE trans_id = :trans_id
                       )
                    ORDER BY log_id
                """), {"trans_id": int(trans_id)}).mappings().all()
            for row in rows:
                item = dict(row)
                item["Database"] = NODE_LABELS[node_name]
                records.append(item)
        except Exception as error:
            records.append({
                "Database": NODE_LABELS[node_name],
                "Error": str(error),
            })
    return records


# ---------------------------------------------------------------------
# Recovery report writer and batch runner
# ---------------------------------------------------------------------
def capture_recovery_case_snapshot(case_data, engines):
    """Capture the database rows and transaction log immediately after a case.

    This matters for Run All: Case 2 changes the database state produced by
    Case 1, and Case 4 changes the state produced by Case 3. Saving snapshots
    ensures each case's report section matches the output immediately after
    that individual case ran.
    """
    case_data["node_rows"] = read_recovery_test_row(engines, case_data["trans_id"])
    case_data["log_records"] = get_recovery_logs_for_transaction(
        engines, case_data["trans_id"]
    )
    return case_data


def run_all_recovery_cases(actual_status, engines):
    """Run Recovery Cases 1 through 4 in their required dependency order.

    Case 2 uses the result produced by Case 1; Case 4 uses the result produced
    by Case 3. Each case's database/log output is snapshotted before the next
    case can change that state. Results are keyed by case number.
    """
    offline = [
        NODE_LABELS[name]
        for name in NODE_ORDER
        if not actual_status.get(name, {}).get("online", False)
    ]
    if offline:
        raise RuntimeError(
            "All three nodes must be online to run all recovery cases. Offline: "
            + ", ".join(offline)
        )

    case1 = capture_recovery_case_snapshot(run_recovery_case_1(actual_status, engines), engines)
    case2 = capture_recovery_case_snapshot(run_recovery_case_2(case1, actual_status, engines), engines)
    case3 = capture_recovery_case_snapshot(run_recovery_case_3(actual_status, engines), engines)
    case4 = capture_recovery_case_snapshot(run_recovery_case_4(case3, actual_status, engines), engines)
    return {1: case1, 2: case2, 3: case3, 4: case4}


def _recovery_report_cell(value):
    """Convert a value to a single safe Markdown table cell."""
    if value is None:
        return ""
    return (
        str(value)
        .replace("|", r"\|")
        .replace("\r", " ")
        .replace("\n", " ")
    )


def _recovery_markdown_table(columns, rows):
    """Render dictionaries as a GitHub-compatible Markdown table."""
    lines = [
        "| " + " | ".join(_recovery_report_cell(column) for column in columns) + " |",
        "|" + "|".join("---" for _ in columns) + "|",
    ]
    for row in rows:
        lines.append(
            "| "
            + " | ".join(_recovery_report_cell(row.get(column)) for column in columns)
            + " |"
        )
    return lines


def _recovery_case_nodes(case_number, case_data):
    """Return the source and target IDs for a recovery case."""
    owner = case_data.get("owner")
    if case_number in (1, 2):
        return owner or "node2", "node0"
    return "node0", owner or "node1"


def _recovery_case_passed_from_rows(case_data, final_rows):
    """Assess the intended result of a recovery case using its displayed data."""
    case_number = int(case_data["case"])
    row_by_node = {row.get("Node"): row for row in final_rows}

    if "write" in case_data:
        write = case_data["write"]
        source_id, _ = _recovery_case_nodes(case_number, case_data)
        source_row = row_by_node.get(NODE_LABELS.get(source_id, source_id), {})
        local_status = str(write.get("local_status") or "").upper()
        local_failed = local_status in {
            "FAILED", "ABORTED", "ABORT", "ERROR", "ROLLED_BACK", "ROLLBACK"
        }
        return (
            not local_failed
            and write.get("replication_status") == "PENDING"
            and source_row.get("Status") == "Present"
        )

    recovery = case_data.get("recovery", {})
    _, target_id = _recovery_case_nodes(case_number, case_data)
    target_row = row_by_node.get(NODE_LABELS.get(target_id, target_id), {})
    return not recovery.get("failed", []) and target_row.get("Status") == "Present"


def recovery_case_passed(case_data, engines):
    """Return True when the expected write/recovery result is visible in MySQL."""
    final_rows = case_data.get("node_rows")
    if final_rows is None:
        final_rows = read_recovery_test_row(engines, case_data["trans_id"])
    return _recovery_case_passed_from_rows(case_data, final_rows)


def format_recovery_report(results, engines):
    """Format complete Recovery Simulation output as a Concurrency-style .md report.

    The report uses the same section/table structure as ``format_report`` for
    Concurrency Simulation and includes the data tables shown in each Recovery
    Simulation case card: write/recovery result, final database state, and the
    transaction's recovery log.
    """
    from datetime import datetime as _datetime

    case_numbers = [number for number in (1, 2, 3, 4) if number in results]
    detailed = {}
    pending_writes = 0
    recovery_failures = 0
    summary_rows = []

    for case_number in case_numbers:
        case_data = results[case_number]
        final_rows = case_data.get("node_rows")
        if final_rows is None:
            final_rows = read_recovery_test_row(engines, case_data["trans_id"])
        log_rows = case_data.get("log_records")
        if log_rows is None:
            log_rows = get_recovery_logs_for_transaction(engines, case_data["trans_id"])
        passed = _recovery_case_passed_from_rows(case_data, final_rows)
        source_id, target_id = _recovery_case_nodes(case_number, case_data)

        if "write" in case_data:
            write = case_data["write"]
            outcome = write.get("replication_status") or "UNKNOWN"
            pending_writes += int(outcome == "PENDING")
        else:
            recovery = case_data.get("recovery", {})
            failed_items = recovery.get("failed", []) or []
            recovery_failures += len(failed_items)
            outcome = (
                f"{recovery.get('applied', 0)} applied; "
                f"{recovery.get('already_received', 0)} already received; "
                f"{len(failed_items)} failed"
            )

        summary_rows.append({
            "Case": f"Case {case_number}",
            "Transaction ID": case_data["trans_id"],
            "Source": NODE_LABELS.get(source_id, source_id),
            "Target": NODE_LABELS.get(target_id, target_id),
            "Outcome": outcome,
            "Verdict": "PASS" if passed else "FAIL",
        })
        detailed[case_number] = {
            "case_data": case_data,
            "source_id": source_id,
            "target_id": target_id,
            "final_rows": final_rows,
            "log_rows": log_rows,
            "passed": passed,
        }

    overall_passed = bool(case_numbers) and all(
        detailed[number]["passed"] for number in case_numbers
    )
    lines = [
        "# Recovery Simulation Report",
        "",
        f"Generated: {_datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        "",
        "This report was generated by `Recovery Simulation/run_simulation.py` "
        "or the Recovery Simulation Streamlit app.",
        "",
        "## Run summary",
        "",
    ]
    metrics = [
        {"Metric": "Cases completed", "Result": f"{len(case_numbers)}/4"},
        {"Metric": "Writes initially marked PENDING", "Result": pending_writes},
        {"Metric": "Recovery failures", "Result": recovery_failures},
        {"Metric": "Overall result", "Result": "PASS" if overall_passed else "FAIL"},
    ]
    lines.extend(_recovery_markdown_table(["Metric", "Result"], metrics))
    lines.extend(["", "## Recovery cases", ""])
    if summary_rows:
        lines.extend(_recovery_markdown_table(
            ["Case", "Transaction ID", "Source", "Target", "Outcome", "Verdict"],
            summary_rows,
        ))
    else:
        lines.append("No recovery cases were completed.")

    for case_number in case_numbers:
        item = detailed[case_number]
        case_data = item["case_data"]
        source_label = NODE_LABELS.get(item["source_id"], item["source_id"])
        target_label = NODE_LABELS.get(item["target_id"], item["target_id"])
        lines.extend([
            "",
            f"## Case {case_number} — {case_data.get('title', 'Recovery case')}",
            "",
            f"Source: `{source_label}` | Target: `{target_label}` | "
            f"Transaction ID: `{case_data['trans_id']}`",
            "",
            str(case_data.get("description", "")),
            "",
        ])

        if "write" in case_data:
            write = case_data["write"]
            summary = [{
                "Transaction ID": case_data["trans_id"],
                "Operation": write.get("operation", "INSERT"),
                "Source": NODE_LABELS.get(write.get("source_node", item["source_id"]), write.get("source_node", item["source_id"])),
                "Target": NODE_LABELS.get(write.get("target_node", item["target_id"]), write.get("target_node", item["target_id"])),
                "Local transaction": write.get("local_status"),
                "Replication": write.get("replication_status"),
            }]
            lines.extend(["**Write and replication result**", ""])
            lines.extend(_recovery_markdown_table(
                ["Transaction ID", "Operation", "Source", "Target", "Local transaction", "Replication"],
                summary,
            ))
            replication_status = write.get("replication_status")
            lines.append("")
            if replication_status == "PENDING":
                lines.append(
                    "WARNING: The source transaction was committed, but replication "
                    "is pending. The recovery event can be replayed when the destination returns."
                )
            elif replication_status == "DONE":
                lines.append("SUCCESS: The local transaction committed and replication completed.")
            else:
                lines.append(f"INFO: Replication status: `{_recovery_report_cell(replication_status)}`")
            if write.get("replication_error"):
                lines.append(f"Replication detail: {_recovery_report_cell(write['replication_error'])}")
            if write.get("event_id"):
                lines.append(f"Recovery event ID: `{_recovery_report_cell(write['event_id'])}`")
            if write.get("tx_id"):
                lines.append(f"Recovery transaction ID: `{_recovery_report_cell(write['tx_id'])}`")
        else:
            recovery = case_data.get("recovery", {})
            failed_items = recovery.get("failed", []) or []
            lines.extend(["**Recovery result**", ""])
            recovery_metrics = [{
                "Pending found": recovery.get("found", 0),
                "Applied": recovery.get("applied", 0),
                "Already received": recovery.get("already_received", 0),
                "Failed": len(failed_items),
            }]
            lines.extend(_recovery_markdown_table(
                ["Pending found", "Applied", "Already received", "Failed"],
                recovery_metrics,
            ))
            lines.append("")
            if failed_items:
                lines.append("ERROR: Some recovery events could not be applied.")
                failed_columns = list(dict.fromkeys(
                    key for entry in failed_items if isinstance(entry, dict) for key in entry
                ))
                if failed_columns:
                    lines.append("")
                    lines.extend(_recovery_markdown_table(failed_columns, failed_items))
            elif recovery.get("found", 0) == 0:
                lines.append("INFO: No pending replication events were found for this source and target.")
            else:
                lines.append("SUCCESS: Pending replication events were processed successfully.")

        lines.extend(["", "**Final database state**", ""])
        if item["final_rows"]:
            final_columns = list(item["final_rows"][0].keys())
            lines.extend(_recovery_markdown_table(final_columns, item["final_rows"]))
        else:
            lines.append("No database-state rows could be read.")

        lines.extend(["", "**Transaction recovery log**", ""])
        if item["log_rows"]:
            log_columns = list(dict.fromkeys(
                key for entry in item["log_rows"] for key in entry
            ))
            lines.extend(_recovery_markdown_table(log_columns, item["log_rows"]))
        else:
            lines.append("No recovery log entries were found for this transaction.")

        lines.extend(["", f"Verdict: **{'PASS' if item['passed'] else 'FAIL'}**", ""])

    lines.extend([
        "## Interpretation",
        "",
        "- Cases 1 and 3 demonstrate a committed local write with a pending replication event.",
        "- Cases 2 and 4 replay pending events after the destination node becomes available.",
        "- Replayed events use the event ID to prevent duplicate application.",
        "",
        "Note: node unavailability is simulated at the application layer. "
        "This runner does not stop or restart a MySQL server.",
    ])
    return "\n".join(lines)
