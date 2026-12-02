# Replica deletion convergence

`Replica` persists the latest record for each key in a SQLite file. `put` writes bytes and `delete` writes a versioned tombstone. Send one replica's `export()` to another replica's `merge(records)`. A record with a greater `(logical_tick, node_id)` replaces an older record. An accepted or observed remote tick advances the local clock, so a subsequent local write can deliberately restore a deleted key. `get` returns `None` for missing and deleted keys. `export` includes tombstones for synchronization.

Each merge is atomic. A conflicting value at the current stamp for a key raises `ConflictingStamp` and leaves the entire merge unapplied. Give each writable local database a stable, unique node ID. This baseline uses full-state exchange between trusted peers. The caller transports snapshots, and tombstones are retained indefinitely. Logical ordering does not correspond to wall-clock order.

## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The sample exchanges synthetic feature-banner values between two temporary databases.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
stale_update=ignored delete=2 reopened=absent replacement=3 value=new
```
