# Replica deletion convergence

`Replica` persists the latest record for each key in a SQLite file. `put` writes bytes and `delete` writes a versioned tombstone. Send one replica's `export()` to another replica's `merge(records)`. A record with a greater `(logical_tick, node_id)` replaces an older record. An accepted or observed remote tick advances the local clock, so a subsequent local write can deliberately restore a deleted key. `get` returns `None` for missing and deleted keys. `export` includes tombstones for synchronization.

Each merge is atomic. A conflicting value at the current stamp for a key raises `ConflictingStamp` and leaves the entire merge unapplied. Give each writable local database a stable, unique node ID. This baseline uses full-state exchange between trusted peers. The caller transports snapshots, and tombstones are retained indefinitely. Logical ordering does not correspond to wall-clock order.

## Managed pair

Pass `members=(primary, standby)` to `__init__` to put two databases under a fixed pair of node names. The first open with `members` adopts the existing database, keeping its records, node identity and clock, and starts at `epoch=1`. A managed database must be reopened with the same `members`; omitting it, changing the order, or using any other pair raises `ValueError`. Databases never adopted keep the plain `put`/`delete`/`merge`/`export` contract.

Frames exchange full state within one epoch:

```python
primary = Replica('primary.db', 'primary', members=('primary', 'standby'))
standby = Replica('standby.db', 'standby', members=('primary', 'standby'))
frame = primary.export_frame()          # Frame(epoch, source, records)
standby.merge_frame(frame)              # returns the count of changed records
```

`merge_frame` keeps the `merge` rules for stamps, clocks and `ConflictingStamp` rollback. A frame must come from the paired node and carry the receiver's current epoch; otherwise `merge_frame` raises `ReplicationRejected` with `reason == 'wrong_peer'` or `'wrong_epoch'` before touching any record. Managed databases reject bare `merge(records)` with `reason == 'frame_required'`.

### Reclaiming tombstones

Only the primary may `compact()`. In one transaction it deletes every tombstone, bumps `epoch`, and returns `(epoch, reclaimed)`. A second call on an unchanged database is a no-op returning the same epoch and zero. Live records and the local clock are untouched. Frames from the previous epoch are rejected as a whole, even if they contain newer clocks or a new key — that is what stops an offline standby from resurrecting reclaimed deletions. The standby re-enters through a snapshot of the new epoch.

### Rebuilding a standby

```python
with primary.open_rebuild() as (header, records):
    # header: RebuildHeader(epoch, source, target, count, tick)
    epoch = standby.install_rebuild(header, records)
```

`open_rebuild` fixes one snapshot for the whole context: header count and tick describe the iteration, writes committed during the context (through any other `Replica` on the same path) never enter it, and closing the context releases the stream. At most one stream is open per database. The iterator is one-shot and sorted by key.

`install_rebuild` replaces the standby's record set wholesale with the snapshot, succeeds only for a strictly newer epoch than the standby has installed, and sets the standby clock to the snapshot tick so later same-epoch frames merge normally. Errors are reported as:

- `wrong_peer` — header source/target or caller role is wrong;
- `wrong_epoch` — the snapshot is not newer than the installed epoch;
- `invalid_snapshot` — malformed header, wrong count, unordered or invalid records.

The installation is one transaction, so a truncated transport, an `OSError` from the iterator, or a process exit mid-install leaves the previous epoch, clock and records intact; retrying the same snapshot then succeeds. Records may not exceed the header tick, the header count must match exactly, and empty snapshots are valid.

Limits: 512 live records per database (tombstones included), 512 records per frame or snapshot, 1–128 UTF-8 bytes per node name or key, and 256 KiB per value. Logical ticks stay below `2**63`.

## Run locally

Python 3.9+ with SQLite 3.24+ and the standard library. The samples exchange synthetic feature-banner values between two temporary databases.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
stale_update=ignored delete=2 reopened=absent replacement=3 value=new
compacted=2 tombstones=1 stale=wrong_epoch bare=frame_required truncated=invalid_snapshot rejoined=2 outsider=removed
```

The second line runs the minimal rebuild flow in `demo.py`: adopt two legacy databases, reclaim a tombstone on the primary, watch the old standby frame get rejected, retry a truncated install, and finish with the primary's snapshot.
