from __future__ import annotations

import json
import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine

from common.replication import NODE_LABELS, owner_for

NODE_ORDER = ("node0", "node1", "node2")


_TRANSACTION_COLUMNS = (
    "trans_id",
    "account_id",
    "newdate",
    "amount",
    "balance",
)

_ROW_SELECT = text("""
    SELECT trans_id, account_id, newdate, amount, balance
    FROM `transaction`
    WHERE trans_id = :trans_id
""")

_ROW_SELECT_FOR_UPDATE = text("""
    SELECT trans_id, account_id, newdate, amount, balance
    FROM `transaction`
    WHERE trans_id = :trans_id
    FOR UPDATE
""")

_LOG_INSERT = text("""
    INSERT INTO recovery_log (
        tx_id, node_id, log_type, event_id, operation, trans_id,
        old_row, new_row, target_node, replication_status
    ) VALUES (
        :tx_id, :node_id, :log_type, :event_id, :operation, :trans_id,
        :old_row, :new_row, :target_node, :replication_status
    )
""")


class RecoveryError(RuntimeError):
    """Raised when a recovery action cannot safely be completed."""


class RecoveryConflict(RecoveryError):
    """Raised when a row is neither the logged old value nor new value."""


def _is_online(node: str, status: dict, engines: dict[str, Engine]) -> bool:
    return bool(status.get(node, {}).get("online")) and node in engines


def _json_default(value: Any) -> str:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return str(value)


def _encode_row(row: dict | None) -> str | None:
    if row is None:
        return None
    return json.dumps(row, default=_json_default, separators=(",", ":"))


def _decode_row(value: str | dict | None) -> dict | None:
    if value is None:
        return None
    return json.loads(value) if isinstance(value, str) else value


def _row_from_db(row) -> dict | None:
    if row is None:
        return None
    return {
        "trans_id": int(row["trans_id"]),
        "account_id": int(row["account_id"]),
        "newdate": _json_default(row["newdate"]),
        "amount": str(row["amount"]),
        "balance": str(row["balance"]),
    }


def _decimal_text(value: Any) -> str:
    number = Decimal(str(value)).normalize()
    return format(number, "f")


def _normalise_row(row: dict | None) -> dict | None:
    if row is None:
        return None

    missing = set(_TRANSACTION_COLUMNS) - set(row)
    if missing:
        raise RecoveryError(
            "A complete transaction row is required. Missing: "
            + ", ".join(sorted(missing))
        )

    return {
        "trans_id": int(row["trans_id"]),
        "account_id": int(row["account_id"]),
        "newdate": str(row["newdate"]),
        "amount": _decimal_text(row["amount"]),
        "balance": _decimal_text(row["balance"]),
    }


def _rows_equal(left: dict | None, right: dict | None) -> bool:
    return _normalise_row(left) == _normalise_row(right)


def _read_row(connection, trans_id: int, *, for_update: bool = False) -> dict | None:
    query = _ROW_SELECT_FOR_UPDATE if for_update else _ROW_SELECT
    result = connection.execute(query, {"trans_id": trans_id}).mappings().first()
    return _row_from_db(result)


def _insert_log(
    connection, *, tx_id: str, node_id: str, log_type: str,
    trans_id: int | None = None, event_id: str | None = None,
    operation: str | None = None, old_row: dict | None = None,
    new_row: dict | None = None, target_node: str | None = None,
    replication_status: str = "NOT_REQUIRED",
) -> int:
    result = connection.execute(
        _LOG_INSERT,
        {
            "tx_id": tx_id,
            "node_id": node_id,
            "log_type": log_type,
            "event_id": event_id,
            "operation": operation,
            "trans_id": trans_id,
            "old_row": _encode_row(old_row),
            "new_row": _encode_row(new_row),
            "target_node": target_node,
            "replication_status": replication_status,
        },
    )
    return int(result.lastrowid)


def _apply_snapshot(connection, trans_id: int, expected_row: dict | None, desired_row: dict | None) -> str:
    current = _read_row(connection, trans_id, for_update=True)
    expected = _normalise_row(expected_row)
    desired = _normalise_row(desired_row)

    if _rows_equal(current, desired):
        return "already_applied"

    if not _rows_equal(current, expected):
        raise RecoveryConflict(
            f"trans_id={trans_id}: current row differs from both logged "
            "old_row and new_row; automatic overwrite was refused."
        )

    if desired is None:
        connection.execute(
            text("DELETE FROM `transaction` WHERE trans_id = :trans_id"),
            {"trans_id": trans_id},
        )
        return "applied"

    if current is None:
        connection.execute(text("""
            INSERT INTO `transaction` (trans_id, account_id, newdate, amount, balance)
            VALUES (:trans_id, :account_id, :newdate, :amount, :balance)
        """), desired)
        return "applied"

    connection.execute(text("""
        UPDATE `transaction`
        SET account_id = :account_id,
            newdate = :newdate,
            amount = :amount,
            balance = :balance
        WHERE trans_id = :trans_id
    """), desired)
    return "applied"


def _record_replication_failure(
    source_engine: Engine, log_id: int,
    error: str, *, attempted: bool,
) -> None:
    with source_engine.begin() as connection:
        connection.execute(text("""
            UPDATE recovery_log
            SET attempts = attempts + :attempted,
                last_error = :last_error,
                replication_status = 'PENDING'
            WHERE log_id = :log_id
        """), {
            "attempted": 1 if attempted else 0,
            "last_error": error[:4000],
            "log_id": log_id,
        })


def _mark_delivered(source_engine: Engine, log_id: int) -> None:
    with source_engine.begin() as connection:
        connection.execute(text("""
            UPDATE recovery_log
            SET replication_status = 'DONE',
                last_error = NULL,
                delivered_at = CURRENT_TIMESTAMP
            WHERE log_id = :log_id
        """), {"log_id": log_id})


def _apply_replica_event(
    target_engine: Engine, *, target_node: str, tx_id: str,
    event_id: str, operation: str, trans_id: int,
    old_row: dict | None, new_row: dict | None,
) -> str:
    with target_engine.begin() as connection:
        existing = connection.execute(text("""
            SELECT log_id
            FROM recovery_log
            WHERE event_id = :event_id
            LIMIT 1
        """), {"event_id": event_id}).first()

        if existing:
            return "already_received"

        _insert_log(
            connection,
            tx_id=tx_id,
            node_id=target_node,
            log_type="START",
        )
        _insert_log(
            connection,
            tx_id=tx_id,
            node_id=target_node,
            log_type="WRITE",
            trans_id=trans_id,
            event_id=event_id,
            operation=operation,
            old_row=old_row,
            new_row=new_row,
        )

        _apply_snapshot(connection, trans_id, old_row, new_row)

        _insert_log(
            connection,
            tx_id=tx_id,
            node_id=target_node,
            log_type="COMMIT",
        )

    return "applied"


def recoverable_write(
    trans_id: int, operation: str, status: dict,
    engines: dict[str, Engine], *,
    new_row: dict | None = None,
) -> dict:
    trans_id = int(trans_id)
    operation = operation.upper()
    if operation not in {"INSERT", "UPDATE", "DELETE"}:
        raise ValueError("operation must be INSERT, UPDATE, or DELETE")

    owner = owner_for(trans_id)
    source_node = "node0" if _is_online("node0", status, engines) else owner
    target_node = owner if source_node == "node0" else "node0"

    if not _is_online(source_node, status, engines):
        raise RecoveryError(f"No writable node is online for trans_id={trans_id}.")

    source_engine = engines[source_node]
    tx_id = uuid.uuid4().hex
    event_id = uuid.uuid4().hex

    with source_engine.connect() as connection:
        old_row = _read_row(connection, trans_id)

    if operation == "INSERT":
        if old_row is not None:
            raise RecoveryError(f"Transaction {trans_id} already exists.")
        desired_row = _normalise_row(new_row)
        if desired_row["trans_id"] != trans_id:
            raise RecoveryError("new_row.trans_id does not match trans_id.")
    elif operation == "UPDATE":
        if old_row is None:
            raise RecoveryError(f"Transaction {trans_id} does not exist.")
        if new_row is None:
            raise RecoveryError("new_row is required for UPDATE.")
        desired_row = _normalise_row({**old_row, **new_row, "trans_id": trans_id})
    else:
        if old_row is None:
            raise RecoveryError(f"Transaction {trans_id} does not exist.")
        desired_row = None

    with source_engine.begin() as connection:
        _insert_log(connection, tx_id=tx_id, node_id=source_node, log_type="START")
        log_id = _insert_log(
            connection,
            tx_id=tx_id,
            node_id=source_node,
            log_type="WRITE",
            trans_id=trans_id,
            event_id=event_id,
            operation=operation,
            old_row=old_row,
            new_row=desired_row,
            target_node=target_node,
            replication_status="PENDING",
        )

    try:
        with source_engine.begin() as connection:
            _apply_snapshot(connection, trans_id, old_row, desired_row)
    except Exception:
        raise

    with source_engine.begin() as connection:
        _insert_log(connection, tx_id=tx_id, node_id=source_node, log_type="COMMIT")

    result = {
        "tx_id": tx_id,
        "event_id": event_id,
        "source_node": source_node,
        "target_node": target_node,
        "trans_id": trans_id,
        "local_status": "COMMITTED",
        "replication_status": "PENDING",
    }

    if not _is_online(target_node, status, engines):
        _record_replication_failure(
            source_engine,
            log_id,
            f"{NODE_LABELS[target_node]} is offline; event queued.",
            attempted=False,
        )
        return result

    try:
        _apply_replica_event(
            engines[target_node],
            target_node=target_node,
            tx_id=tx_id,
            event_id=event_id,
            operation=operation,
            trans_id=trans_id,
            old_row=old_row,
            new_row=desired_row,
        )
        _mark_delivered(source_engine, log_id)
        result["replication_status"] = "DONE"
    except Exception as error:
        _record_replication_failure(
            source_engine,
            log_id,
            str(error),
            attempted=True,
        )

    return result


def _query_pending_events(engine: Engine, limit: int, target_node: str | None = None) -> list[dict]:
    limit = max(1, min(int(limit), 1000))
    target_filter = "AND rl.target_node = :target_node" if target_node else ""
    query = text(f"""
        SELECT rl.log_id, rl.tx_id, rl.node_id, rl.event_id,
               rl.operation, rl.trans_id, rl.old_row, rl.new_row,
               rl.target_node, rl.attempts, rl.last_error, rl.created_time
        FROM recovery_log rl
        WHERE rl.log_type = 'WRITE'
        AND rl.replication_status = 'PENDING'
        {target_filter}
        AND EXISTS (
            SELECT 1
            FROM recovery_log AS commit_log
            WHERE commit_log.tx_id = rl.tx_id
            AND commit_log.log_type = 'COMMIT'
        )
        AND NOT EXISTS (
            SELECT 1
            FROM recovery_log AS abort_log
            WHERE abort_log.tx_id = rl.tx_id
            AND abort_log.log_type = 'ABORT'
        )
        ORDER BY rl.log_id ASC
        LIMIT :limit
    """)
    params = {"limit": limit}
    if target_node:
        params["target_node"] = target_node

    with engine.connect() as connection:
        rows = connection.execute(query, params).mappings().all()

    events = []
    for row in rows:
        event = dict(row)
        event["old_row"] = _decode_row(event["old_row"])
        event["new_row"] = _decode_row(event["new_row"])
        events.append(event)
    return events


def get_pending_events(engine: Engine, limit: int = 200) -> list[dict]:
    return _query_pending_events(engine, limit)


def recover_pending_from_source(source_node: str, target_node: str, engines: dict[str, Engine], limit: int = 200) -> dict:
    if source_node not in engines or target_node not in engines:
        raise RecoveryError("Both source and target nodes must be online.")

    source_engine = engines[source_node]
    events = _query_pending_events(source_engine, limit, target_node)

    applied = 0
    already_received = 0
    failed = []

    for event in events:
        try:
            outcome = _apply_replica_event(
                engines[target_node],
                target_node=target_node,
                tx_id=event["tx_id"],
                event_id=event["event_id"],
                operation=event["operation"],
                trans_id=int(event["trans_id"]),
                old_row=event["old_row"],
                new_row=event["new_row"],
            )
            _mark_delivered(source_engine, int(event["log_id"]))
            if outcome == "already_received":
                already_received += 1
            else:
                applied += 1
        except Exception as error:
            _record_replication_failure(
                source_engine,
                int(event["log_id"]),
                str(error),
                attempted=True,
            )
            failed.append({
                "event_id": event["event_id"],
                "trans_id": event["trans_id"],
                "error": str(error),
            })

    return {
        "source_node": source_node,
        "target_node": target_node,
        "found": len(events),
        "applied": applied,
        "already_received": already_received,
        "failed": failed,
    }


def _redo_logged_write(engine: Engine, write: dict, later_writes: list[dict]) -> str:
    trans_id = int(write["trans_id"])
    old_row = _decode_row(write["old_row"])
    new_row = _decode_row(write["new_row"])

    with engine.begin() as connection:
        current = _read_row(connection, trans_id)
        if _rows_equal(current, new_row):
            return "already_applied"
        if _rows_equal(current, old_row):
            return _apply_snapshot(connection, trans_id, old_row, new_row)

        # If a later committed write already produced the current row image,
        # this earlier redo is superseded and must not overwrite newer data.
        for later in later_writes:
            if int(later["trans_id"]) != trans_id:
                continue
            later_new = _decode_row(later["new_row"])
            if _rows_equal(current, later_new):
                return "superseded_by_later_write"

        raise RecoveryConflict(
            f"trans_id={trans_id}: current row cannot be reconciled with "
            "the committed log sequence."
        )


def recover_local_transactions(engine: Engine, node_id: str) -> dict:
    with engine.connect() as connection:
        checkpoint = connection.execute(text("""
            SELECT log_id, new_row
            FROM recovery_log
            WHERE log_type = 'CHECKPOINT'
            ORDER BY log_id DESC
            LIMIT 1
        """)).mappings().first()

        checkpoint_id = int(checkpoint["log_id"]) if checkpoint else 0
        checkpoint_data = _decode_row(checkpoint["new_row"]) if checkpoint else {}
        active_at_checkpoint = set(
            (checkpoint_data or {}).get("active_transactions", [])
        )

        start_query = text("""
            SELECT tx_id, MIN(log_id) AS start_id
            FROM recovery_log
            WHERE log_type = 'START'
            AND (log_id > :checkpoint_id OR tx_id IN :active_ids)
            GROUP BY tx_id
            ORDER BY start_id
        """).bindparams(bindparam("active_ids", expanding=True))
        start_rows = connection.execute(start_query, {
            "checkpoint_id": checkpoint_id,
            "active_ids": tuple(active_at_checkpoint) or ("",),
        }).mappings().all()

        tx_ids = [row["tx_id"] for row in start_rows]
        if not tx_ids:
            return {"node_id": node_id, "undone": [], "redone": [], "conflicts": []}

        log_query = text("""
            SELECT log_id, tx_id, log_type, event_id, 
                   operation, trans_id, old_row, new_row
            FROM recovery_log
            WHERE tx_id IN :tx_ids
            ORDER BY log_id ASC
        """).bindparams(bindparam("tx_ids", expanding=True))
        log_rows = connection.execute(
            log_query, {"tx_ids": tuple(tx_ids)}
        ).mappings().all()

    by_tx: dict[str, list[dict]] = {}
    for row in log_rows:
        by_tx.setdefault(row["tx_id"], []).append(dict(row))

    undone, redone, conflicts = [], [], []

    for tx_id, records in by_tx.items():
        has_commit = any(row["log_type"] == "COMMIT" for row in records)
        has_abort = any(row["log_type"] == "ABORT" for row in records)
        writes = [row for row in records if row["log_type"] == "WRITE"]

        if has_abort:
            continue

        if not has_commit:
            for write in reversed(writes):
                try:
                    with engine.begin() as connection:
                        _apply_snapshot(
                            connection,
                            int(write["trans_id"]),
                            _decode_row(write["new_row"]),
                            _decode_row(write["old_row"]),
                        )
                except Exception as error:
                    conflicts.append({"tx_id": tx_id, "error": str(error)})
                    break
            else:
                with engine.begin() as connection:
                    _insert_log(
                        connection,
                        tx_id=tx_id,
                        node_id=node_id,
                        log_type="ABORT",
                    )
                undone.append(tx_id)
            continue

        if tx_id in active_at_checkpoint:
            writes = [row for row in writes if int(row["log_id"]) > checkpoint_id]

        committed_writes = [
            row
            for other_tx, other_records in by_tx.items()
            if any(item["log_type"] == "COMMIT" for item in other_records)
            for row in other_records
            if row["log_type"] == "WRITE"
        ]

        failed = False
        for write in writes:
            later_writes = [
                item for item in committed_writes
                if int(item["log_id"]) > int(write["log_id"])
            ]
            try:
                _redo_logged_write(engine, write, later_writes)
            except Exception as error:
                conflicts.append({"tx_id": tx_id, "error": str(error)})
                failed = True
                break
        if not failed:
            redone.append(tx_id)

    return {
        "node_id": node_id,
        "undone": undone,
        "redone": redone,
        "conflicts": conflicts,
    }


def create_checkpoint(engine: Engine, node_id: str) -> int:
    with engine.begin() as connection:
        active = connection.execute(text("""
            SELECT sl.tx_id
            FROM recovery_log sl
            WHERE sl.log_type = 'START'
            AND NOT EXISTS (
                SELECT 1
                FROM recovery_log AS el
                WHERE el.tx_id = sl.tx_id
                AND el.log_type IN ('COMMIT', 'ABORT')
            )
            GROUP BY sl.tx_id
        """)).scalars().all()

        result = connection.execute(_LOG_INSERT, {
            "tx_id": uuid.uuid4().hex,
            "node_id": node_id,
            "log_type": "CHECKPOINT",
            "event_id": None,
            "operation": None,
            "trans_id": None,
            "old_row": None,
            "new_row": _encode_row({"active_transactions": list(active)}),
            "target_node": None,
            "replication_status": "NOT_REQUIRED",
        })
        return int(result.lastrowid)


def recover_node(node_id: str, status: dict, engines: dict[str, Engine], limit: int = 200) -> dict:
    if node_id not in engines or not _is_online(node_id, status, engines):
        raise RecoveryError(f"{NODE_LABELS.get(node_id, node_id)} is not online.")

    local_result = recover_local_transactions(engines[node_id], node_id)
    incoming = []

    for source_node in NODE_ORDER:
        if source_node == node_id or not _is_online(source_node, status, engines):
            continue
        incoming.append(
            recover_pending_from_source(
                source_node,
                node_id,
                engines,
                limit,
            )
        )

    return {
        "node_id": node_id,
        "local_recovery": local_result,
        "incoming_replication": incoming,
    }


def get_recovery_log(engine: Engine, limit: int = 200) -> list[dict]:
    limit = max(1, min(int(limit), 1000))
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT log_id, tx_id, node_id, log_type, event_id, operation,
                   trans_id, target_node, replication_status, attempts,
                   last_error, created_time, delivered_at
            FROM recovery_log
            ORDER BY log_id DESC
            LIMIT :limit
        """), {"limit": limit}).mappings().all()
    return [dict(row) for row in rows]
