"""Concurrency and consistency simulation for the transactions database.

The module is deliberately free of Streamlit imports so the same runners can
be used by the standalone Streamlit app and by the CLI report generator.

Each case uses real threads, real connections, and a dedicated temporary row:
``trans_id = 9900000`` (even, so it lives on Node 0 and Node 1). The row is
seeded before the run and deleted afterwards, so real data is never touched.
"""

import threading
import time
from datetime import datetime

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from .replication import NODE_LABELS, replicate_write


NODE_ORDER = ["node0", "node1", "node2"]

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


# ---------------------------------------------------------------------
# Engine / logging helpers
# ---------------------------------------------------------------------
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
    engines = build_engines(nodes, "READ COMMITTED")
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
            "isolation": "READ COMMITTED",
            "description": (
                "Two read-only transactions on Node 0 and Node 1 start "
                "together and each read the same transaction twice. "
                "READ COMMITTED gives each statement a fresh snapshot, so "
                "both reads return the same value because no other "
                "transaction commits between them."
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
