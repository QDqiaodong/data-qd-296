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

## On-demand ordinary-key repair

Two sites of the same epoch can each write ordinary keys while disconnected. Instead of exchanging a whole frame, one site publishes a manifest of its committed ordinary keys and the other requests only the bodies it is actually missing. The caller owns the transport: metadata first, then the bodies needed for this round. Both sites keep accepting local writes throughout.

`open_repair()` is the source-side context manager. It fixes one committed view and yields `(offer, fetch)`:

- `offer` is `RepairOffer(epoch, source, tick, entries)`, where `tick` is the source's ordinary-key clock (possibly zero) and `entries` is a tuple of `RepairEntry(key, tick, node, size, digest)` sorted strictly by key, tombstones included.
- For a live value, `size` is its byte length (non-negative; empty `bytes` is live) and `digest` is `hashlib.sha256(value).digest()`. For a tombstone both are `None`. The manifest never carries bodies.
- `fetch(keys)` accepts a non-empty, strictly ascending tuple of keys that are live on the manifest. It returns a one-shot iterator of `Record`s in request order. Invalid requests raise `ValueError`. If a listed revision can no longer be served, `fetch` ends the attempt with `ReplicationRejected('repair_stale')` even after yielding some bodies. Closing the context releases the transfer resources.

The target calls `repair_from(open_remote)`, where `open_remote` is a no-argument context factory yielding the same `(offer, fetch)` pair. It may wrap the peer's `open_repair` directly or carry the data across a process boundary; the target touches no source state outside the factory. If no bodies are needed, `fetch` is never called. Each attempt compares the manifest against one committed target view using the ordinary `(tick, node)` rule:

- A higher source revision requests its live body. If the target already holds a live value of the same length and digest, the body is reused and only the revision is updated.
- Missing keys, tombstones and empty live values follow their usual semantics.
- Same revision but different content or deletion state raises `ConflictingStamp`; no side is chosen. `wrong_peer` and `wrong_epoch` are raised before any body request.

`repair_from` returns `(offer.tick, count)` where `count` is the number of keys actually added or replaced. All bodies, revisions and tombstones commit in one transaction that advances the target clock to `max(local, offer.tick)` even when nothing was requested. Validation of the response (versions, order, keys, lengths, digests) covers the whole batch before writing: missing/excess items or an invalid manifest raise `ReplicationRejected('invalid_repair')`.

If concurrent local writes push the final key count over 512, the whole repair is rejected with `record_limit`. If a body that was going to be reused is rewritten after the request but the source revision still wins, the target may finish the attempt or reopen the factory once and re-plan from a fresh manifest. Ordinary writes, body reads and transport waits may overlap the repair. Any failure leaves the repair's keys and clock unimported; a process that dies mid-transfer reopens to its previously committed local writes. `OSError` from the transport propagates unchanged and a later retry with the same factory succeeds.

```python
from contextlib import contextmanager
from replica import Replica

primary = Replica('primary.db', 'primary', members=('primary', 'standby'))
standby = Replica('standby.db', 'standby', members=('primary', 'standby'))

# open_repair is already a no-argument context factory, so it can be passed
# straight through on one process.  A real transport wraps it to move the
# manifest and requested bodies to the other machine:
tick, changed = standby.repair_from(primary.open_repair)

# For a network/file transport, decorate the wrapper as a context factory:
@contextmanager
def open_remote():
    with primary.open_repair() as (offer, fetch):
        yield offer, fetch        # exchange metadata, then stream bodies

tick, changed = standby.repair_from(open_remote)
```

An interrupted transfer is retried with the same factory; previously committed local writes are kept:

```python
try:
    standby.repair_from(open_remote)      # may raise OSError mid-stream
except OSError:
    standby = Replica('standby.db', 'standby',
                      members=('primary', 'standby'))
    standby.repair_from(open_remote)      # reopens a fresh manifest
```

Only one repair may be in progress per database, and `compact`/`install_rebuild` are scheduled outside a repair. Repair is available on managed replicas only; an unmanaged database raises `ValueError`. Limits match the managed key space: at most 512 manifest entries (and thus at most 512 keys per `fetch` request), 1–128 UTF-8 bytes per node name or key, 256 KiB per value, and ticks below `2**63`. A manifest lists a source database whose live values can far exceed a 72 MiB address-space budget: only the manifest metadata is held at once, and requested bodies stream one at a time.

## Runtime configuration activation

A managed database can publish a `runtime.manifest` release through the ordinary `publish_release` path and then activate the complete configuration it describes. The winning revision of the release key `runtime.manifest` is the target revision; the release bytes themselves are stored and exchanged exactly like any other release value. The manifest body is a UTF-8 JSON object with at most 512 members:

```json
{
  "renderer": ["cfg.renderer", 10, "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"],
  "route": ["cfg.route", 0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"]
}
```

Each member maps an **application read name** (1–128 UTF-8 bytes, unique) to `[ordinary_key, byte_count, lowercase_sha256_hex]`. The ordinary key has the same 1–128 byte name constraint; `byte_count` is a non-boolean integer from 0 to 256 KiB (so `true` is rejected); the digest is exactly 64 lowercase hex characters. Multiple read names may reference one ordinary key and identical content is stored once by `(length, digest)`. An empty object `{}` activates a configuration with no items.

`activate_runtime(*, before_switch=None)` runs the admission in one committed local view of the winning manifest and the ordinary keys it references:

- no winning `runtime.manifest` revision, or the winning release deleted the key → `ReplicationRejected('runtime_no_manifest')`;
- the JSON or any member fails the shape rules above → `ReplicationRejected('runtime_invalid_manifest')`;
- a referenced ordinary key is missing, is a tombstone, or its length/SHA-256 differs from the declaration → `ReplicationRejected('runtime_not_ready')`. Empty `bytes` is a valid body, and an already stored runtime body never substitutes for the current ordinary key.

If the current winning revision is already the enabled revision, the call returns `(revision, False)` immediately and does not re-check the ordinary keys or invoke the callback. Otherwise the caller may pass `before_switch`: a zero-argument callback invoked exactly once after the target and all its bodies are first confirmed and before the switch. Independent instances may write ordinary keys, publish releases and open runtime reads inside it; an `OSError` raised by the callback (or by body preparation) propagates unchanged. The final switch runs in one transaction and re-checks that `runtime.manifest` is still the current winning revision and that every declared ordinary key still matches the original length and digest (new stamps on identical bytes are fine). A changed target revision or drifted body raises `ReplicationRejected('runtime_changed')` and leaves the previously enabled configuration untouched. Success returns `(newly_enabled_revision, True)`. Failures and process exits before the switch never change the runtime configuration and cannot undo committed writes made by independent instances; retrying the same configuration reuses content-addressed bodies instead of copying them again.

`open_runtime()` is a context manager yielding `(revision, read)`:

```python
with db.open_runtime() as (revision, read):
    body = read('renderer')      # bytes, or None when this version lacks the name
```

Before the first successful activation `revision` is `None` and every legal name reads `None`. `read(name)` validates the name with the manifest name constraint and raises `ValueError` for illegal names; an unknown-but-legal name returns `None`. The revision and the name-to-digest mapping are fixed when the context enters, so repeated reads are stable while other activations complete and other contexts see new versions. Enabled versions are stored as immutable local state (manifest mappings plus content-addressed bodies in the database) and remain fully readable after reopening. Later ordinary-key writes or deletes, `compact()`, `install_rebuild()`, repair and release re-judgement never alter an enabled configuration or an already opened view; those operations keep their own contracts. The entries point only at local state, and each database has its own runtime configuration. The two new entry points exist on managed replicas only; an unmanaged database raises `ValueError`.

The activation streams and hashes one ordinary body at a time and copies bodies into the content-addressed store one at a time, so a process capped at 72 MiB virtual address space can enable and read item-by-item a legal configuration with at least 96 MiB of distinct bodies (384 × 256 KiB). For one activation the peak growth of the database directory (main database, WAL, runtime bodies and staging files) is at most the total bytes of target content absent from the previously enabled configuration, deduplicated by length and digest, plus 12 MiB; a new manifest that changes only a few bodies copies only those bodies. Callers schedule at most one activation and two open read contexts per database at a time and keep `compact`/`install_rebuild` outside activations.

A minimal runnable example — the manifest's ordinary keys are missing first, the activation refuses, the bodies are filled, and the application keeps reading the complete old configuration while a later switch is prepared:

```python
import hashlib, json, tempfile
from pathlib import Path
from replica import Replica, ReplicationRejected

def manifest(spec):
    return json.dumps({name: [key, len(body), hashlib.sha256(body).hexdigest()]
                       for name, (key, body) in spec.items()},
                      separators=(',', ':')).encode()

with tempfile.TemporaryDirectory() as tmp:
    db = Replica(Path(tmp) / 'app.db', 'primary', members=('primary', 'standby'))
    old_body, new_body = b'login-page-v1', b'login-page-v2'

    # 1) The manifest is published before its ordinary-key bodies are synced.
    rev_a = db.publish_release((), (('runtime.manifest', manifest({
        'renderer': ('cfg.renderer', old_body),
        'route': ('cfg.route', b'/api/v1')})),)).revision
    try:
        db.activate_runtime()
    except ReplicationRejected as exc:
        assert exc.reason == 'runtime_not_ready'

    with db.open_runtime() as (revision, read):
        assert revision is None and read('renderer') is None

    # 2) The referenced ordinary keys arrive; A activates as one complete set.
    db.put('cfg.renderer', old_body)
    db.put('cfg.route', b'/api/v1')
    assert db.activate_runtime() == (rev_a, True)

    old_view = db.open_runtime()
    old_rev, old_read = old_view.__enter__()
    assert old_read('renderer') == old_body

    # 3) Publish B and align its bodies; the callback is the deterministic
    #    hand-off point where another instance may still change the keys.
    rev_b = db.publish_release((), (('runtime.manifest', manifest({
        'renderer': ('cfg.renderer', new_body),
        'route': ('cfg.route', b'/api/v2')})),)).revision
    db.put('cfg.renderer', new_body)
    db.put('cfg.route', b'/api/v2')

    def before_switch():
        assert old_read('renderer') == old_body   # the old version stays complete

    assert db.activate_runtime(before_switch=before_switch) == (rev_b, True)
    assert old_read('renderer') == old_body       # context pinned at entry
    old_view.__exit__(None, None, None)

    with db.open_runtime() as (revision, read):
        assert revision == rev_b and read('renderer') == new_body
```

The same flow with the missing-key refusal, a mid-switch drift (`runtime_changed`), a process exiting inside `before_switch`, late release re-judgement reverting the winning manifest, and a rebuild replacing the ordinary-key set is exercised by `test_runtime.py`; `demo.py` prints a one-line walkthrough as its fourth demonstration.

## Hot-reloading runtime service on a Unix socket

`RuntimeService` exposes the enabled runtime configuration to same-machine applications over one fixed `AF_UNIX/SOCK_STREAM` socket while the serving process is replaced underneath them. Construct it with the database path, the local node, the managed `members`, a caller-owned `socket_path` and an optional `send_buffer` (4096–65536, requested as each client's `SO_SNDBUF`), and start/stop it as a context manager:

```python
from runtime_service import RuntimeService

with RuntimeService(db_path, 'standby', members=('primary', 'standby'),
                    socket_path='/run/myapp/runtime.sock') as service:
    ...   # accept loop runs in background worker subprocesses
```

Startup spawns a worker subprocess that opens one pinned `open_runtime()` view of the currently enabled revision. With no configuration ever enabled it raises `ReplicationRejected('runtime_service_unready')` and removes the socket it tried to create. The socket path must be free at startup: an existing path is left untouched and an `OSError` is raised. The same listening socket lives for the whole service context, so clients reconnect to the identical address across takeovers and never discover a new path. On exit the service closes every client, terminates and reaps every worker it started, and removes only the socket file it created.

### Wire protocol

Clients use `AF_UNIX/SOCK_STREAM`. The first packet is a four-byte big-endian length followed by a UTF-8 JSON document, `{"revision":[tick,node]}` (the revision is informational; the worker always answers with the revision it pinned). Every later request is two big-endian unsigned length bytes followed by 1–128 UTF-8 bytes holding an application read name; requests may be split across writes or pipelined. Each complete request gets one reply framed as a four-byte length plus UTF-8 JSON: `{"revision":[tick,node],"body":...}`, where a live value is a standard Base64 string, a zero-byte body is an empty string and a name absent from that revision is `null`. The first packet, every reply and every error packet share the four-byte framing. A request length outside 1–128 or invalid UTF-8 produces `{"error":"bad_request"}` and ends the session, after the replies for all earlier complete requests have been delivered in order.

A client may shut down its write side and then read every queued reply up to EOF; a request left as a partial fragment at sender EOF is discarded. At most four concurrent sessions are admitted across the active and draining workers; when full, a connection receives only `{"error":"busy"}` and is closed. A client that stalls while reading applies backpressure on its own socket without blocking other sessions, capacity rejects or a takeover, because each worker is a separate process and the parent's selector never blocks on one client.

### Takeover and draining

Each worker fixes one revision when it becomes ready and serves that revision for its whole lifetime; a session is routed to one worker at admission and stays pinned to it even after a takeover. `service.reload(*, before_promote=None)` starts a candidate worker. After the candidate confirms it can read its pinned revision but before it accepts any client, `before_promote(pid, revision)` is invoked once; the old worker keeps accepting sessions while it runs, so the callback's duration is not charged against the five-second readiness deadline. At a single hand-off point the service then confirms the candidate is still alive and that its pinned revision equals the revision enabled in the database at that moment, and only then switches routing. Failures are reported through `ReplicationRejected.reason`:

- `runtime_worker_failed` — the candidate exited or never became ready within five seconds; the candidate is reaped and the current service keeps serving;
- `runtime_service_changed` — the candidate is alive but the enabled revision changed during the callback; an enable committed after the hand-off waits for the next `reload`, the service never follows the database automatically;
- `runtime_service_draining` — an older worker still holds sessions, so a third process is refused and no new worker is started.

An exception raised by the callback propagates unchanged and likewise discards only the candidate. A successful `reload` returns the new worker's revision, even when the same revision was restarted. The previous worker then only finishes the sessions it already owned; when its last session ends it exits and is reaped automatically. `service.wait_drained(timeout)` returns `True` once that worker is gone (or when there is none) and `False` if the timeout expires first. An unexpected worker death may end the sessions it owned; those connections are not transparently retried.

```python
import json, socket

def connect(socket_path):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(socket_path)
    hello = json.dumps({'revision': [tick, node]}).encode()
    sock.sendall(len(hello).to_bytes(4, 'big') + hello)
    return sock

def read_name(sock, name):
    raw = name.encode()
    sock.sendall(len(raw).to_bytes(2, 'big') + raw)
    header = b''
    while len(header) < 4:
        header += sock.recv(4 - len(header))
    length = int.from_bytes(header, 'big')
    payload = b''
    while len(payload) < length:
        payload += sock.recv(length - len(payload))
    return json.loads(payload.decode())

with RuntimeService(db_path, 'standby', members=MEMBERS,
                    socket_path=socket_path) as service:
    client = connect(socket_path)
    print(read_name(client, 'renderer'))     # revision A body

    # Operations publishes revision B through an independent Replica, fills
    # its bodies and activates it, then asks the service to take over.
    revision_b = service.reload()

    # Sessions opened before the reload keep reading A until they close; new
    # sessions read B over the same socket path.
    client.shutdown(socket.SHUT_WR)           # finish, then drain replies/EOF
    client.close()
    service.wait_drained(10)                  # old worker exits once idle
```

While old sessions are still open, a further `reload` returns `runtime_service_draining`; the operator should let existing clients finish (or close them), call `wait_drained`, and only then promote the next revision. Reopening the database with a fresh `Replica` after the service stops still reads the last enabled revision and its bodies directly. The end-to-end takeover, backpressure, half-close, capacity and draining behavior, including a candidate killed or invalidated at the hand-off point, is covered by `test_runtime_service.py`.

## Resumable recovery-point archives

A managed replica can archive one committed view of its ordinary keys into a separately mounted local directory and later restore a few mistaken keys from it without rolling back the whole database, any release, or the enabled runtime configuration.

`save_recovery(directory, *, after_body=None)` writes the recovery point into the caller-owned `directory`. A first call fixes one committed ordinary-key view; ordinary `put`/`delete`/`get` through an independent instance keep working while the archive runs, because the view is a WAL read snapshot and bodies stream out one at a time. The completion marker is `manifest.json`, a UTF-8 JSON object with:

- `version` (integer `1`), `members` (the ordered node names), `source` (the local node), `epoch` and `tick` (the ordinary-key clock of the view);
- `entries`, strictly sorted by key, each `[key, tick, node, size, digest]`. Tombstones carry `null` for both `size` and `digest`; a live value (including zero-byte `b''`) carries its byte length and lowercase SHA-256 hex digest. Bodies are stored once per digest as `bodies/<digest>`, so identical content on different keys occupies one file.

There is no `manifest.json` while the archive is unfinished. A process that exits mid-transfer leaves the fully persisted bodies in place; calling `save_recovery` again with the same directory fixes a fresh committed view, verifies each matching body already on disk and reuses it, repairs any corrupted body, and discards bodies the new view does not reference. A view is never stitched together from two snapshots: every index entry and every body comes from the one view selected by that attempt. When a body is newly written and durably fsynced, `after_body(digest, size)` is invoked once, in order, and only after it returns is the next body confirmed; the body is already readable from `bodies/<digest>` during the callback, even though `manifest.json` does not exist yet. An `OSError` raised by the callback propagates unchanged and leaves the directory resumable. Re-calling on an already completed, intact archive returns the original index without changing any file or invoking the callback; a corrupted completed archive raises `ReplicationRejected('recovery_invalid')`, and an archive whose source node or members differ raises `recovery_wrong_source`. At most one unfinished archive runs per source database and one saver per directory, both enforced with advisory locks.

`recover_ordinary(directory, *, epoch, expected, before_apply=None)` restores selected keys from a completed archive whose `source` and `members` match this database. `epoch` is the caller-observed **live** epoch (an older archive epoch is allowed; a future archive epoch raises `recovery_wrong_epoch`). `expected` maps one to thirty-two distinct ordinary keys to the live `(tick, node)` revision the caller observed, or `None` when the key has no live record (missing or tombstoned — tombstones have revisions too). The manifest and every body the requested keys need are fully validated first: an absent marker is `recovery_incomplete`, while a malformed index or a missing/corrupt required body is `recovery_invalid`. When everything needed is staged and before the live store is touched, `before_apply()` (if given) is called once with no arguments; an independent instance may write inside it and an `OSError` propagates unchanged.

The actual write is one atomic transaction that re-checks the live epoch and **every** expected revision. Any mismatch rejects the whole batch with `recovery_changed` and consumes no ordinary clock tick. Accepted changes follow the archive semantics — an archived live value is written, while an archived tombstone or an archive-absent key ends unreadable (an already unreadable key gets no new record); an identical live value is not rewritten, and empty `bytes` stays a live value. Changed keys receive consecutive new local `Record` versions in ascending key order starting one tick above the pre-commit clock, and the method returns the new records (an empty tuple when nothing changed). The new records exchange through the ordinary frame API; releases, the enabled runtime configuration and its readers, the live epoch and the database identity are never touched. Both entry points exist on managed replicas only — an unmanaged database raises `ValueError`.

Because each body is streamed and hashed one value at a time and each archive body is a single fsynced file, a process capped at 72 MiB of virtual address space can save and resume a legal recovery point holding at least 96 MiB of distinct bodies. The source database directory grows by at most 12 MiB beyond its pre-save peak (WAL and temporary files counted) for the bounded concurrent writes, and each save's archive-directory peak is at most the deduplicated body total of the view it selected plus 12 MiB.

```python
import tempfile
from pathlib import Path
from replica import Replica, ReplicationRejected

MEMBERS = ('primary', 'standby')
with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    db = Replica(tmp / 'site.db', 'primary', members=MEMBERS)
    db.put('empty', b'')              # zero-byte live value in the archive
    db.delete('gone')                 # tombstone in the archive
    db.put('live', b'archive-live')
    archive = tmp / 'archive'

    # An interrupted first attempt leaves no manifest but keeps bodies that
    # already reached disk; resuming with the same directory reuses them.
    seen = []
    def after_body(digest, size):
        seen.append(digest)
        if len(seen) == 1:
            raise OSError('connection lost')
    try:
        db.save_recovery(archive, after_body=after_body)
    except OSError:
        pass
    assert not (archive / 'manifest.json').exists()
    index = db.save_recovery(archive)     # resume against a fresh view
    assert (archive / 'manifest.json').exists()

    # Mistaken edits must now be selectively undone.
    db.put('empty', b'mistaken')
    db.put('gone', b'mistaken')
    db.put('live', b'mistaken')
    db.put('never', b'mistaken')
    expected = {record.key: record.stamp for record in db.export()}

    # Someone fixes one key before the apply: rewriting it with the same bytes
    # still changes its revision, so re-read the live revisions and re-request
    # instead of forcing the operator's stale view back into place.
    def before_apply():
        Replica(tmp / 'site.db', 'primary',
                members=MEMBERS).put('empty', b'mistaken')
    try:
        db.recover_ordinary(archive, epoch=1, expected=expected,
                            before_apply=before_apply)
    except ReplicationRejected as exc:
        assert exc.reason == 'recovery_changed'
    db = Replica(tmp / 'site.db', 'primary', members=MEMBERS)
    expected = {record.key: record.stamp for record in db.export()
                if record.key in ('empty', 'gone', 'live', 'never')}
    records = db.recover_ordinary(archive, epoch=1, expected=expected)
    assert db.get('empty') == b'' and db.get('live') == b'archive-live'
    assert db.get('gone') is None and db.get('never') is None
    print([record.key for record in records])
```

The interrupted save/resume, content-addressed body reuse, the `recovery_incomplete`/`recovery_invalid`/`recovery_changed`/`recovery_wrong_epoch`/`recovery_wrong_source` decisions, the 96 MiB-under-72 MiB heavy scenario and the selective restore alongside a preserved release and enabled runtime configuration are covered by `test_recovery.py`; `demo.py` prints a one-line walkthrough as its fifth demonstration.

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
repair=4/3 fetched=route then=5/1 local_kept=kept interrupted=nothing-imported retried=extra
runtime=missing->not_ready filled->A callback=runtime_changed keeps=A switched=B old_view=A new_view=B repeat=False
recovery=restored/4 retried_bodies=2 stale=recovery_changed resume=reused
```

The second line runs the minimal rebuild flow in `demo.py`: adopt two legacy databases, reclaim a tombstone on the primary, watch the old standby frame get rejected, retry a truncated install, and finish with the primary's snapshot. The third line runs a minimal on-demand repair: only the missing body is fetched, a later source write is picked up on the next round, and an interrupted transfer imports nothing but is retried successfully. The fourth line runs the runtime-configuration flow: a manifest whose ordinary keys are absent is rejected, the bodies are filled and version A activates, a callback-induced drift aborts the B switch while A keeps serving, B then switches atomically, a pre-switch reader remains pinned to A, and a repeated activation of B is a no-op. The fifth line runs the recovery-point flow: an interrupted archive resumes against the same directory while reusing the body already persisted, a stale selective request is rejected with `recovery_changed`, and the successful restore recovers the empty value, the archive body and the two deletions in key order.
