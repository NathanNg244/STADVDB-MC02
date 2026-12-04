# Recovery and Replication Report

Generated: 2026-12-05 06:08:42

Node 0 stores the central transaction copy. Node 1 owns even `trans_id` values, and Node 2 owns odd `trans_id` values. Cases 1 and 3 show a committed local write while replication is pending; Cases 2 and 4 restore the target node and replay the pending event.

## Recovery scenarios

| Case | Scenario | Replication path | Expected result |
|---|---|---|---|
| Case 1 | Fragment → Central replication failure | Node 2 → Node 0 | Local commit; remote event pending |
| Case 2 | Central node recovery | Node 2 → Node 0 | Replay pending event; both copies present |
| Case 3 | Central → Fragment replication failure | Node 0 → Node 1 | Local commit; remote event pending |
| Case 4 | Fragment node recovery | Node 0 → Node 1 | Replay pending event; both copies present |

## Case 1 - Fragment → Central replication failure

Node 0 is treated as unavailable. Node 2 commits the odd-ID transaction locally and keeps the replication event pending for Node 0.

Transaction ID: `99058165`
Replication path: Node 2 → Node 0

| Time | Transaction | Node | Action | Value | Wait (s) |
|---|---|---|---|---|---:|
| 22:08:03.000 | Recovery TX 0a76d69b | Node 2 | START | Source transaction started |  |
| 22:08:03.000 | Recovery TX 0a76d69b | Node 2 | WRITE-AHEAD LOG (INSERT) | PENDING → Node 0 |  |
| 22:08:03.000 | Recovery TX 0a76d69b | Node 2 | COMMIT | Source transaction committed |  |

Observed values:

| Observation | Value |
|---|---|
| Source node | Node 2 |
| Target node | Node 0 |
| Operation | INSERT |
| Local transaction | COMMITTED |
| Replication status | PENDING |
| Recovery event ID | b0c5978ce33d40b1843894844af17828 |
| Recovery transaction ID | 0a76d69bea0540058309352e1ece87b9 |
| Replication detail | Node 0 is offline; event queued. |

Final state:

| Node | Status | trans_id | account_id | newdate | amount | balance | Expected |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Node 0 | No row | 99058165 |  |  |  |  | No row (pending) |
| Node 1 | No row | 99058165 |  |  |  |  | No row |
| Node 2 | Present | 99058165 | 1 | 2026-12-05 | 100.0 | 1000.0 | Present |

Verdict: **EXPECTED — LOCAL COMMIT; REPLICATION PENDING**

## Case 2 - Central node recovery

Node 0 is available again. The recovery process reads committed pending events from the fragment's recovery_log and applies them to Node 0.

Transaction ID: `99058165`
Replication path: Node 2 → Node 0

| Time | Transaction | Node | Action | Value | Wait (s) |
|---|---|---|---|---|---:|
| 22:08:03.000 | Recovery TX 0a76d69b | Node 2 | START | Source transaction started |  |
| 22:08:03.000 | Recovery TX 0a76d69b | Node 2 | WRITE-AHEAD LOG (INSERT) | PENDING → Node 0 |  |
| 22:08:03.000 | Recovery TX 0a76d69b | Node 2 | COMMIT | Source transaction committed |  |
| 22:08:09.000 | Recovery TX 0a76d69b | Node 0 | START | Replica transaction started |  |
| 22:08:09.000 | Recovery TX 0a76d69b | Node 0 | Apply replicated WRITE (INSERT) | Event b0c5978c recorded |  |
| 22:08:09.000 | Recovery TX 0a76d69b | Node 0 | COMMIT | Replica transaction committed |  |
| 22:08:09.000 | Recovery TX 0a76d69b | Node 2 | REPLICATION ACK | DONE → Node 0 |  |

Observed values:

| Observation | Value |
|---|---|
| Source node | Node 2 |
| Target node | Node 0 |
| Pending events found | 2 |
| Events applied | 2 |
| Already received / skipped | 0 |
| Failed events | 0 |

Final state:

| Node | Status | trans_id | account_id | newdate | amount | balance | Expected |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Node 0 | Present | 99058165 | 1 | 2026-12-05 | 100.0 | 1000.0 | Present |
| Node 1 | No row | 99058165 |  |  |  |  | No row |
| Node 2 | Present | 99058165 | 1 | 2026-12-05 | 100.0 | 1000.0 | Present |

Verdict: **RECOVERED — REPLICATION CAUGHT UP**

## Case 3 - Central → Fragment replication failure

Node 1 is treated as unavailable. Node 0 commits the even-ID transaction locally and leaves its replication event pending for Node 1.

Transaction ID: `98288198`
Replication path: Node 0 → Node 1

| Time | Transaction | Node | Action | Value | Wait (s) |
|---|---|---|---|---|---:|
| 22:08:20.000 | Recovery TX 9add43a6 | Node 0 | START | Source transaction started |  |
| 22:08:20.000 | Recovery TX 9add43a6 | Node 0 | WRITE-AHEAD LOG (INSERT) | PENDING → Node 1 |  |
| 22:08:21.000 | Recovery TX 9add43a6 | Node 0 | COMMIT | Source transaction committed |  |

Observed values:

| Observation | Value |
|---|---|
| Source node | Node 0 |
| Target node | Node 1 |
| Operation | INSERT |
| Local transaction | COMMITTED |
| Replication status | PENDING |
| Recovery event ID | 8ef3b641d40c40f6a04071b99f278e73 |
| Recovery transaction ID | 9add43a6280c490781a9ef4836d819e2 |
| Replication detail | Node 1 is offline; event queued. |

Final state:

| Node | Status | trans_id | account_id | newdate | amount | balance | Expected |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Node 0 | Present | 98288198 | 1 | 2026-12-05 | 100.0 | 1000.0 | Present |
| Node 1 | No row | 98288198 |  |  |  |  | No row (pending) |
| Node 2 | No row | 98288198 |  |  |  |  | No row |

Verdict: **EXPECTED — LOCAL COMMIT; REPLICATION PENDING**

## Case 4 - Fragment node recovery

Node 1 is available again. It receives the committed pending event from Node 0 and records the event ID so the same event cannot be applied twice.

Transaction ID: `98288198`
Replication path: Node 0 → Node 1

| Time | Transaction | Node | Action | Value | Wait (s) |
|---|---|---|---|---|---:|
| 22:08:20.000 | Recovery TX 9add43a6 | Node 0 | START | Source transaction started |  |
| 22:08:20.000 | Recovery TX 9add43a6 | Node 0 | WRITE-AHEAD LOG (INSERT) | PENDING → Node 1 |  |
| 22:08:21.000 | Recovery TX 9add43a6 | Node 0 | COMMIT | Source transaction committed |  |
| 22:08:37.000 | Recovery TX 9add43a6 | Node 0 | REPLICATION ACK | DONE → Node 1 |  |
| 22:08:37.000 | Recovery TX 9add43a6 | Node 1 | START | Replica transaction started |  |
| 22:08:37.000 | Recovery TX 9add43a6 | Node 1 | Apply replicated WRITE (INSERT) | Event 8ef3b641 recorded |  |
| 22:08:37.000 | Recovery TX 9add43a6 | Node 1 | COMMIT | Replica transaction committed |  |

Observed values:

| Observation | Value |
|---|---|
| Source node | Node 0 |
| Target node | Node 1 |
| Pending events found | 1 |
| Events applied | 1 |
| Already received / skipped | 0 |
| Failed events | 0 |

Final state:

| Node | Status | trans_id | account_id | newdate | amount | balance | Expected |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Node 0 | Present | 98288198 | 1 | 2026-12-05 | 100.0 | 1000.0 | Present |
| Node 1 | Present | 98288198 | 1 | 2026-12-05 | 100.0 | 1000.0 | Present |
| Node 2 | No row | 98288198 |  |  |  |  | No row |

Verdict: **RECOVERED — REPLICATION CAUGHT UP**

## Interpretation

- Cases 1 and 3 intentionally leave the remote copy behind while the source transaction is committed and its recovery event remains pending.
- Cases 2 and 4 replay the committed pending event to the recovered target node. The target records the same event ID to support idempotent replay.
- A PENDING result in Case 1 or Case 3 is the expected simulated outage state; it is not the same as a failed local commit.

## Simulation notes

- Node unavailability is simulated at the application layer; this app does not stop or restart a MySQL server.
- The `Time` column uses `created_time` and `delivered_at` values from `recovery_log`.
- `Wait (s)` is left blank because the recovery log schema does not record wait durations.
- Each case's node state and recovery log are captured immediately after that case, before a later recovery case changes the database.