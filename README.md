# STADVDB-MC02

Distributed transactions database project with three MySQL nodes:

- **Node 0** is the origin/full copy.
- **Node 1** stores even `trans_id` fragments.
- **Node 2** stores odd `trans_id` fragments.

## Applications

| Folder | Purpose |
|---|---|
| `Node 0/` | Transactions webapp centered on Node 0 (full copy). |
| `Node 1/` | Transactions webapp centered on Node 1 (even-ID fragment). |
| `Node 2/` | Transactions webapp centered on Node 2 (odd-ID fragment). |
| `Concurrency Simulation/` | Standalone app that runs the concurrency and consistency cases. |
| `common/` | Shared replication and locking helpers used by every app. |
| `CONCURRENCY_REPORT.md` | Generated results of the three simulation cases. |

All three webapps have the same UI and CRUD features; only the home node
differs.

## Home node behavior

Each app prefers its home node for reads, but still reaches the full dataset
through the other nodes.

| App | Reads when all nodes are online | Fallback |
|---|---|---|
| Node 0 | Node 0 (full copy) | Merge online fragments |
| Node 1 | Node 1 + Node 2 (full dataset) | Node 0 full copy if a fragment is down |
| Node 2 | Node 2 + Node 1 (full dataset) | Node 0 full copy if a fragment is down |

Writes are identical from every app: Node 0 plus the parity owner (even ID ->
Node 1, odd ID -> Node 2). The advisory lock is also global, so users on
different webapps cannot write the same row at the same time.

## Running the webapps

Use a separate terminal for each app, starting from the repository root. The
apps read their own folder's `secrets.toml`, so the shell directory does not
change which database configuration is used.

```powershell
# Node 0
cd "Node 0"
pip install -r requirements.txt
streamlit run app.py

# Node 1 (new terminal, from the repository root)
streamlit run "Node 1/app.py" --server.port 8503

# Node 2 (new terminal, from the repository root)
streamlit run "Node 2/app.py" --server.port 8504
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

Connection settings live in each app folder under
`.streamlit/secrets.toml`, with `[node0]`, `[node1]`, and `[node2]` sections.
`Node 1/`, `Node 2/`, and `Concurrency Simulation/` each have their own copy.
