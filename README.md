# STADVDB-MC02

Distributed transactions database project with three MySQL nodes:

- **Node 0** is the origin/full copy.
- **Node 1** stores even `trans_id` fragments.
- **Node 2** stores odd `trans_id` fragments.

## Applications

| Folder | Purpose |
|---|---|
| `Node 0/` | Main transactions webapp (view, search, create, update, delete). |
| `Concurrency Simulation/` | Standalone app that runs the concurrency and consistency cases. |
| `common/` | Shared replication and locking helpers used by both apps. |
| `CONCURRENCY_REPORT.md` | Generated results of the three simulation cases. |

## Running the main app

```powershell
cd "Node 0"
pip install -r requirements.txt
streamlit run app.py
```

## Running the concurrency simulation

From the repository root:

```powershell
streamlit run "Concurrency Simulation/app.py" --server.port 8502
```

Click **Run Case 1**, **Run Case 2**, **Run Case 3**, or **Run All**. Each case
prints a transaction log, observed values, the final state of every node, and a
consistency verdict. **Save report to file** writes `CONCURRENCY_REPORT.md` at
the repository root.

To generate the report without the UI:

```powershell
python "Concurrency Simulation/run_simulation.py"
```

The runner exits non-zero if any case is inconsistent.

## Simulation cases

| Case | Scenario | Isolation level |
|---|---|---|
| 1 | Concurrent transactions read the same item. | `REPEATABLE READ` |
| 2 | One transaction updates an item while others read it. | `REPEATABLE READ` |
| 3 | Concurrent transactions update the same item. | `SERIALIZABLE` |

Every case uses a temporary row (`trans_id = 9900000`, even, owned by Node 1)
that is seeded before the run and deleted afterwards, so real data is never
modified.

## Concurrency safety

Writes to the two relevant nodes are serialized per `trans_id` with a MySQL
advisory lock (`GET_LOCK('txn_<trans_id>', 10)`) held across the dual write.
The lock is taken on Node 0 when it is online, otherwise on the owning
fragment, and is always released on the same connection. Updates also use
`SELECT ... FOR UPDATE` on the authoritative node. Two app instances therefore
cannot interleave a create/update/delete on the same row or leave the nodes
disagreeing.

## Configuration

Connection settings live in `Node 0/.streamlit/secrets.toml` under the
`[node0]`, `[node1]`, and `[node2]` sections. `Concurrency Simulation/` has its
own copy at `Concurrency Simulation/.streamlit/secrets.toml`.
