"""Application-level replication and locking helpers.

Every write goes to Node 0 (the full copy) and to the parity-owning fragment:
even ``trans_id`` -> Node 1, odd ``trans_id`` -> Node 2.

Writes are serialized per ``trans_id`` with a MySQL advisory lock on Node 0
(falling back to the owning fragment when Node 0 is offline). The lock is held
for the whole dual write so two app instances cannot interleave the two nodes.
"""

from contextlib import contextmanager

from sqlalchemy import text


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


def replicate_write(trans_id, statement, params, status, engines, lock_row=False):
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


@contextmanager
def transaction_lock(trans_id, status, engines, timeout=10):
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
