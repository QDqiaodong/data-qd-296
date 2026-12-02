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

## Configuration releases

Managed replicas additionally carry an independent configuration-release key space. Releases never touch the ordinary `records` table: `compact()` and `install_rebuild()` cannot clean or overwrite them, and they keep their own clock that ordinary writes never reset. A `Release(tick, node, checks, writes)` is one atomic configuration change whose revision is `(tick, node)`.

- `checks` is a tuple of `(key, expected_revision)` pairs, sorted by unique key. `expected_revision` is either a `(tick, node)` revision or `None`, meaning no applied release has ever written that key.
- `writes` is a tuple of 1–16 `(key, value)` pairs, sorted by unique key. `value` is `bytes`, or `None` to delete. A deletion records its revision, so reading `(revision, None)` is distinct from the `(None, None)` returned for a key never written.
- Only keys named in `checks` are verified; an unconditional release passes an empty `checks` tuple. The same key may appear in both a check and a write.

```python
from replica import Replica, ReplicationRejected

primary = Replica('primary.db', 'primary', members=('primary', 'standby'))
standby = Replica('standby.db', 'standby', members=('primary', 'standby'))

# One initial, unconditional multi-key release shared by both sites.
initial = primary.publish_release(
    (), (('quota', b'q0'), ('renderer', b'r0'), ('route', b'rt0')))
standby.merge_releases('primary', primary.iter_releases())

# A later release only applies while the renderer revision still matches.
try:
    primary.publish_release(
        (('renderer', initial.revision),),
        (('quota', None), ('renderer', b'rA')))   # delete quota, update renderer
except ReplicationRejected as exc:
    assert exc.reason == 'unsatisfied_release'    # precondition no longer holds
```

A failed publish leaves no candidate and consumes no revision number. `read_release(keys)` returns `{key: (revision, value)}` from one committed view (at most sixteen keys), and `release_status(revision)` reports `'applied'`, `'blocked'`, or `None` for a revision never received.

### Reconnecting and re-judging

`iter_releases()` exports this node's own committed releases — including releases later blocked — in revision order. The transport may reorder, truncate or resend them. `merge_releases(source, releases)` takes the peer name and a one-shot iterator. Both sites replay every candidate they know, starting from an empty configuration in `(tick, node)` order, checking each candidate against the revisions that earlier applied releases produced. A candidate whose checks all match applies all of its writes; otherwise the whole candidate is marked `'blocked'` and writes no key revision. A late release can therefore unblock an earlier one, or block releases that had applied temporarily. Once both sites hold the same candidate set, their reads and statuses are identical.

```python
# Standby consumes the primary's exports; exact resends count as zero new
# candidates and a same-revision payload mismatch raises ConflictingStamp and
# rejects the whole batch.
added = standby.merge_releases('primary', primary.iter_releases())
for revision, value in standby.read_release(
        ('quota', 'renderer', 'route')).items():
    print(revision, value)
```

### Retrying an interrupted receive

At most one receive batch runs against a database at a time, but independent instances can still publish and read while a batch is being consumed; staged remote candidates stay invisible until the batch commits. An `OSError` raised by the input iterator propagates unchanged, no candidate from the batch becomes visible, and local publishes made meanwhile are retained. Reopen and retry with the same input — resends are deduplicated.

```python
def transport():
    yield from fetched_releases          # one-shot iterator over the peer's data
    # ...may raise OSError halfway through

try:
    standby.merge_releases('primary', transport())
except OSError:
    standby = Replica('standby.db', 'standby',
                      members=('primary', 'standby'))
    standby.merge_releases('primary', transport())   # safe to retry
```

Release limits: at most 16 checks and 1–16 writes per release, 128 candidates recorded per node, 512 distinct keys across all candidates, 128 items per receive batch (resends included), and 16 keys per `read_release`. Values follow the managed 256 KiB cap. A 72 MiB address-space process can receive and judge a 96 MiB batch: payloads stream one release at a time, staging commits into the final tables, and the target's peak extra storage stays within the sum of the input values plus 16 MiB. The release entry points are only available on managed replicas; an unmanaged database raises `ValueError`.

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
