# Concurrency and Consistency Report

Generated: 2026-12-05 08:41:17

Temporary transaction used for every case: `trans_id = 9900000` (even ID, owned by Node 1). The row is seeded before each case and deleted afterwards.

## Isolation levels

| Case | Isolation level |
|---|---|
| Case 1 | READ COMMITTED |
| Case 2 | REPEATABLE READ |
| Case 3 | SERIALIZABLE |

## Case 1 - Concurrent transactions reading the same item

Two read-only transactions on Node 0 and Node 1 start together and each read the same transaction twice. READ COMMITTED gives each statement a fresh snapshot, so both reads return the same value because no other transaction commits between them.

Isolation level: `READ COMMITTED`

| Time | Transaction | Node | Action | Value | Wait (s) |
|---|---|---|---|---|---|
| 08:41:13.977 | Transaction B (reader) | Node 1 | SELECT balance | 1000.0 |  |
| 08:41:13.977 | Transaction A (reader) | Node 0 | SELECT balance | 1000.0 |  |
| 08:41:14.187 | Transaction B (reader) | Node 1 | SELECT balance (again) | 1000.0 |  |
| 08:41:14.187 | Transaction A (reader) | Node 0 | SELECT balance (again) | 1000.0 |  |

Observed values:

| Observation | Balance |
|---|---|
| Reader on Node 1 | 1000.00 |
| Reader on Node 0 | 1000.00 |

Final state:

| Node | Balance | Expected |
|---|---|---|
| Node 0 | 1000.00 | 1000.00 |
| Node 1 | 1000.00 | 1000.00 |
| Node 2 |  |  |

Verdict: **CONSISTENT**


## Case 2 - Writer updating while other transactions read

The writer updates the row on Node 0 to 1100 and then replicates it to Node 1. Reader 1 reads Node 0 while the write is uncommitted and sees the old value (1000). Reader 2 waits on the app-level lock, then reads Node 1 and sees the new value (1100). Neither reader sees a dirty or partial value.

Isolation level: `REPEATABLE READ`

| Time | Transaction | Node | Action | Value | Wait (s) |
|---|---|---|---|---|---|
| 08:41:15.152 | Transaction W (writer) | Node 0 | GET_LOCK | acquired | 0.02 |
| 08:41:15.308 | Transaction W (writer) | Node 0 | SELECT ... FOR UPDATE | 1000.0 |  |
| 08:41:15.318 | Transaction W (writer) | Node 0 | UPDATE balance | 1100.0 |  |
| 08:41:15.550 | Transaction R1 (reader) | Node 0 | SELECT balance | 1000.0 |  |
| 08:41:15.570 | Transaction W (writer) | Node 0 | COMMIT | 1100.0 |  |
| 08:41:15.612 | Transaction W (writer) | Node 1 | UPDATE balance | 1100.0 |  |
| 08:41:15.612 | Transaction W (writer) | Node 0 | RELEASE_LOCK |  |  |
| 08:41:15.630 | Transaction R2 (reader) | Node 0 | GET_LOCK | acquired | 0.11 |
| 08:41:15.666 | Transaction R2 (reader) | Node 1 | SELECT balance | 1100.0 |  |
| 08:41:15.666 | Transaction R2 (reader) | Node 0 | RELEASE_LOCK |  |  |

Observed values:

| Observation | Balance |
|---|---|
| Reader on Node 0 (during write) | 1000.00 |
| Reader on Node 1 (after wait) | 1100.00 |

Final state:

| Node | Balance | Expected |
|---|---|---|
| Node 0 | 1100.00 | 1100.00 |
| Node 1 | 1100.00 | 1100.00 |
| Node 2 |  |  |

Verdict: **CONSISTENT**


## Case 3 - Concurrent writers updating the same item

Two writers add 150 and 100 to the same row at the same time. Both sessions use SERIALIZABLE and the app-level lock serializes the cross-node writes. The second writer reads the value committed by the first, so no update is lost and the final balance is 1250 on both nodes.

Isolation level: `SERIALIZABLE`

| Time | Transaction | Node | Action | Value | Wait (s) |
|---|---|---|---|---|---|
| 08:41:16.706 | Transaction B (+100) | Node 0 | GET_LOCK | acquired | 0.02 |
| 08:41:16.874 | Transaction B (+100) | Node 0 | SELECT ... FOR UPDATE | 1000.0 |  |
| 08:41:17.085 | Transaction B (+100) | Node 0 | UPDATE balance | 1100.0 |  |
| 08:41:17.105 | Transaction B (+100) | Node 0 | COMMIT | 1100.0 |  |
| 08:41:17.141 | Transaction B (+100) | Node 1 | UPDATE balance | 1100.0 |  |
| 08:41:17.141 | Transaction B (+100) | Node 0 | RELEASE_LOCK |  |  |
| 08:41:17.159 | Transaction A (+150) | Node 0 | GET_LOCK | acquired | 0.34 |
| 08:41:17.177 | Transaction A (+150) | Node 0 | SELECT ... FOR UPDATE | 1100.0 |  |
| 08:41:17.387 | Transaction A (+150) | Node 0 | UPDATE balance | 1250.0 |  |
| 08:41:17.409 | Transaction A (+150) | Node 0 | COMMIT | 1250.0 |  |
| 08:41:17.448 | Transaction A (+150) | Node 1 | UPDATE balance | 1250.0 |  |
| 08:41:17.448 | Transaction A (+150) | Node 0 | RELEASE_LOCK |  |  |

Final state:

| Node | Balance | Expected |
|---|---|---|
| Node 0 | 1250.00 | 1250.00 |
| Node 1 | 1250.00 | 1250.00 |
| Node 2 |  |  |

Verdict: **CONSISTENT**
