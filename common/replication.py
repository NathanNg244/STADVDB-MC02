"""Application-level replication and locking helpers.

Every write goes to Node 0 (the full copy) and to the parity-owning fragment:
even ``trans_id`` -> Node 1, odd ``trans_id`` -> Node 2.

Writes are serialized per ``trans_id`` with a MySQL advisory lock on Node 0
(falling back to the owning fragment when Node 0 is offline). The lock is held
for the whole dual write so two app instances cannot interleave the two nodes.
"""

from __future__ import annotations


from contextlib import contextmanager
from sqlalchemy import text
from sqlalchemy.engine import Engine

NODE_LABELS = {
    "node0": "Node 0",
    "node1": "Node 1",
    "node2": "Node 2",
}


def join_labels(labels):
    """Format a list of node labels as ``Node 0 and Node 1``."""
    if len(labels) == 1:
        return labels[0]
    return ", ".join(labels[:-1]) + " and " + labels[-1]


def owner_for(trans_id):
    """Fragment that owns an ID: Node 1 for even IDs, Node 2 for odd IDs."""
    return "node1" if int(trans_id) % 2 == 0 else "node2"


def replication_targets(trans_id, status, engines):
    """Targets in write order: Node 0 first (when online), then the owner."""
    targets = []

    if status.get("node0", {}).get("online"):
        targets.append(("node0", engines["node0"]))

    fragment = owner_for(trans_id)
    if status.get(fragment, {}).get("online"):
        targets.append((fragment, engines[fragment]))

    return targets


def replicate_write(trans_id, statement, params, status, engines, lock_row = False):
    """Apply the same write to Node 0 and the owning fragment.

    ``lock_row`` additionally runs ``SELECT ... FOR UPDATE`` on the first target
    inside the same transaction as the write, so in-node writers also serialize.
    """
    targets = replication_targets(trans_id, status, engines)
    if not targets:
        raise RuntimeError(
            f"No online node available for transaction {int(trans_id)}."
        )

    applied = []
    for index, (name, engine) in enumerate(targets):
        try:
            with engine.begin() as connection:
                if lock_row and index == 0:
                    connection.execute(
                        text(
                            "SELECT trans_id FROM `transaction` "
                            "WHERE trans_id = :trans_id FOR UPDATE"
                        ),
                        {"trans_id": int(trans_id)},
                    ).fetchone()
                connection.execute(text(statement), params)
        except Exception as e:
            already = (
                f" Already applied to {join_labels(applied)}."
                if applied else ""
            )
            raise RuntimeError(
                f"Replication failed on {NODE_LABELS[name]}: {e}.{already}"
            ) from e
        applied.append(NODE_LABELS[name])

    return applied


def recoverable_replicate_write(
    trans_id: int, operation: str, status: dict,
    engines: dict[str, Engine], *,
    new_row: dict | None = None,
) -> dict:
    from common.recovery import (
        RecoveryConflict,
        RecoveryError,
        _TRANSACTION_COLUMNS,
        _apply_replica_event,
        _apply_snapshot,
        _insert_log,
        _is_online,
        _mark_delivered,
        _normalise_row,
        _read_row,
        _record_replication_failure,
        _rows_equal,
        uuid,
    )

    # --------------------------------------------------
    # 1. Validate input
    # --------------------------------------------------

    try:
        trans_id = int(trans_id)
    except (TypeError, ValueError) as error:
        raise ValueError("trans_id must be an integer.") from error

    if trans_id <= 0:
        raise ValueError("trans_id must be greater than zero.")

    operation = str(operation).strip().upper()

    if operation not in {"INSERT", "UPDATE", "DELETE"}:
        raise ValueError("operation must be INSERT, UPDATE, or DELETE.")

    # --------------------------------------------------
    # 2. Select source and target nodes
    # --------------------------------------------------

    owner_node = owner_for(trans_id)

    if _is_online("node0", status, engines):
        source_node = "node0"
        target_node = owner_node
    else:
        source_node = owner_node
        target_node = "node0"

    if not _is_online(source_node, status, engines):
        raise RecoveryError(f"No writable node is online for trans_id = {trans_id}.")

    source_engine = engines[source_node]
    target_online = _is_online(target_node, status, engines)

    # --------------------------------------------------
    # 3. Read the original row
    # --------------------------------------------------

    with source_engine.begin() as connection:
        # Lock the existing row before reading its old image. The advisory
        # transaction_lock held by the caller also serializes application writes.
        connection.execute(
            text(
                "SELECT trans_id FROM `transaction` "
                "WHERE trans_id = :trans_id FOR UPDATE"
            ),
            {"trans_id": trans_id},
        ).first()
        old_row = _read_row(connection, trans_id)

    # --------------------------------------------------
    # 4. Prepare the new row
    # --------------------------------------------------

    if operation == "INSERT":
        if old_row is not None:
            raise RecoveryError(f"Transaction {trans_id} already exists.")

        if new_row is None:
            raise RecoveryError("new_row is required for INSERT.")

        desired_row = _normalise_row(new_row)

        if desired_row["trans_id"] != trans_id:
            raise RecoveryError("new_row.trans_id does not match trans_id.")

    elif operation == "UPDATE":
        if old_row is None:
            raise RecoveryError(f"Transaction {trans_id} does not exist.")

        if new_row is None:
            raise RecoveryError("new_row is required for UPDATE.")

        unknown_columns = set(new_row) - set(_TRANSACTION_COLUMNS)

        if unknown_columns:
            raise RecoveryError(
                "Unsupported transaction columns: "
                + ", ".join(sorted(unknown_columns))
            )

        if ("trans_id" in new_row and int(new_row["trans_id"]) != trans_id):
            raise RecoveryError("new_row.trans_id does not match trans_id.")

        # Merge modified values with the original row.
        desired_row = _normalise_row({
            **old_row,
            **new_row,
            "trans_id": trans_id,
        })

    else:
        if old_row is None:
            raise RecoveryError(f"Transaction {trans_id} does not exist.")

        if new_row is not None:
            raise RecoveryError("Do not pass new_row for DELETE.")

        desired_row = None

    # --------------------------------------------------
    # 5. Check source and target consistency
    # --------------------------------------------------

    if target_online:
        with engines[target_node].begin() as connection:
            connection.execute(
                text(
                    "SELECT trans_id FROM `transaction` "
                    "WHERE trans_id = :trans_id FOR UPDATE"
                ),
                {"trans_id": trans_id},
            ).first()
            target_old_row = _read_row(connection, trans_id)

        if not _rows_equal(old_row, target_old_row):
            raise RecoveryConflict(
                f"Node data mismatch for trans_id = {trans_id}. "
                "Recover pending events before accepting another write."
            )

    # --------------------------------------------------
    # 6. Generate transaction and event identifiers
    # --------------------------------------------------

    tx_id = uuid.uuid4().hex
    event_id = uuid.uuid4().hex

    # --------------------------------------------------
    # 7. Write START and WRITE records first
    # --------------------------------------------------

    with source_engine.begin() as connection:
        _insert_log(
            connection,
            tx_id = tx_id,
            node_id = source_node,
            log_type = "START",
        )

        log_id = _insert_log(
            connection,
            tx_id = tx_id,
            node_id = source_node,
            log_type = "WRITE",
            event_id = event_id,
            operation = operation,
            trans_id = trans_id,
            old_row = old_row,
            new_row = desired_row,
            target_node = target_node,
            replication_status = "PENDING",
        )

    # --------------------------------------------------
    # 8. Apply local modification and COMMIT
    # --------------------------------------------------

    try:
        with source_engine.begin() as connection:
            _apply_snapshot(
                connection,
                trans_id,
                old_row,
                desired_row,
            )

            _insert_log(
                connection,
                tx_id = tx_id,
                node_id = source_node,
                log_type = "COMMIT",
            )

    except Exception as write_error:
        try:
            with source_engine.connect() as connection:
                committed = connection.execute(text("""
                    SELECT 1
                    FROM recovery_log
                    WHERE tx_id = :tx_id
                    AND log_type = 'COMMIT'
                    LIMIT 1
                """), {"tx_id": tx_id,}).first() is not None
        except Exception as verify_error:
            raise RecoveryError(
                f"The local result for tx_id = {tx_id} is unknown. "
                "Do not retry this write until local recovery is run."
            ) from verify_error

        if not committed:
            try:
                with source_engine.begin() as connection:
                    _insert_log(
                        connection,
                        tx_id = tx_id,
                        node_id = source_node,
                        log_type = "ABORT",
                    )
            except Exception as abort_error:
                raise RecoveryError(
                    f"The local write failed and its ABORT record "
                    f"could not be saved. Recovery is required "
                    f"for tx_id = {tx_id}."
                ) from abort_error

            raise RecoveryError(
                f"{operation} for trans_id = {trans_id} was rolled back: "
                f"{write_error}"
            ) from write_error

    # --------------------------------------------------
    # 9. Prepare result
    # --------------------------------------------------

    result = {
        "tx_id": tx_id,
        "event_id": event_id,
        "operation": operation,
        "trans_id": trans_id,
        "source_node": source_node,
        "target_node": target_node,
        "local_status": "COMMITTED",
        "replication_status": "PENDING",
        "replication_result": None,
        "applied_nodes": [source_node],
        "replication_error": None,
    }

    # --------------------------------------------------
    # 10. Handle offline target
    # --------------------------------------------------

    if not target_online:
        offline_error = (f"{NODE_LABELS[target_node]} is offline; event queued.")

        try:
            _record_replication_failure(
                source_engine,
                log_id,
                offline_error,
                attempted = False,
            )
        except Exception as log_error:
            result["replication_error"] = (
                f"{offline_error} "
                f"Could not update last_error: {log_error}"
            )

        else:
            result["replication_error"] = offline_error

        return result

    # --------------------------------------------------
    # 11. Replicate the committed event
    # --------------------------------------------------

    try:
        replication_result = _apply_replica_event(
            engines[target_node],
            target_node = target_node,
            tx_id = tx_id,
            event_id = event_id,
            operation = operation,
            trans_id = trans_id,
            old_row = old_row,
            new_row = desired_row,
        )
    except Exception as replication_error:
        try:
            _record_replication_failure(
                source_engine,
                log_id,
                str(replication_error),
                attempted = True,
            )
        except Exception as log_error:
            result["replication_error"] = (
                f"{replication_error}; "
                f"could not update source log: {log_error}"
            )

        else:
            result["replication_error"] = str(replication_error)

        return result

    # --------------------------------------------------
    # 12. Mark replication as DONE
    # --------------------------------------------------

    try:
        _mark_delivered(
            source_engine,
            log_id,
        )

    except Exception as acknowledgement_error:
        try:
            _record_replication_failure(
                source_engine,
                log_id,
                str(acknowledgement_error),
                attempted = False,
            )

        except Exception:
            pass

        result["replication_error"] = (
            "Destination applied the event, but the source "
            f"acknowledgement could not be saved: "
            f"{acknowledgement_error}"
        )

        result["replication_result"] = replication_result

        return result

    result["replication_status"] = "DONE"
    result["replication_result"] = replication_result
    result["applied_nodes"] = [source_node, target_node]

    return result


@contextmanager
def transaction_lock(trans_id, status, engines, timeout = 10):
    """Hold the app-level advisory lock for one ``trans_id``.

    The lock is acquired and released on the same connection, because MySQL
    advisory locks are scoped to the connection. ``GET_LOCK`` succeeds across
    app instances as long as they use the same lock name and coordinator.
    """
    trans_id = int(trans_id)
    lock_owner = (
        "node0"
        if status.get("node0", {}).get("online")
        else owner_for(trans_id)
    )

    if not status.get(lock_owner, {}).get("online"):
        raise RuntimeError(
            f"Cannot lock transaction {trans_id}: "
            f"{NODE_LABELS[lock_owner]} is offline."
        )

    lock_name = f"txn_{trans_id}"
    connection = engines[lock_owner].connect()

    try:
        acquired = connection.execute(
            text("SELECT GET_LOCK(:lock_name, :timeout)"),
            {"lock_name": lock_name, "timeout": int(timeout)},
        ).scalar()
        connection.commit()

        if acquired != 1:
            raise RuntimeError(
                f"Transaction {trans_id} is busy; another operation is in "
                "progress. Try again."
            )

        try:
            yield lock_owner
        finally:
            try:
                connection.execute(
                    text("SELECT RELEASE_LOCK(:lock_name)"),
                    {"lock_name": lock_name},
                )
                connection.commit()
            except Exception:
                # Closing the connection also releases the advisory lock.
                pass
    finally:
        connection.close()
