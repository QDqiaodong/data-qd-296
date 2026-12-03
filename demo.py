import hashlib
import json
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from replica import Frame, Replica, ReplicationRejected

MEMBERS = ('primary', 'standby')


def exercise(root):
    left_path, right_path = root / 'left.db', root / 'right.db'
    left, right = Replica(left_path, 'left'), Replica(right_path, 'right')
    left.put('banner', b'old')
    right.merge(left.export())
    assert right.get('banner') == b'old'
    stale = right.export()
    deletion = left.delete('banner')
    assert left.merge(stale) == 0
    assert right.merge(left.export()) == 1
    right = Replica(right_path, 'right')
    assert right.get('banner') is None and right.export() == (deletion,)
    replacement = right.put('banner', b'new')
    assert replacement.tick > deletion.tick
    assert left.merge(right.export()) == 1
    return deletion.tick, replacement.tick, left.get('banner')


def rejoin(root):
    primary_path, standby_path = root / 'primary.db', root / 'standby.db'
    primary = Replica(primary_path, 'primary')
    standby = Replica(standby_path, 'standby')
    primary.put('banner', b'old')
    primary.put('keep', b'v')
    standby.put('banner', b'old')
    standby.merge(primary.export())
    standby.put('outsider', b'private')

    # Stop writing, then adopt both databases as a managed pair.
    primary = Replica(primary_path, 'primary', members=MEMBERS)
    standby = Replica(standby_path, 'standby', members=MEMBERS)

    deletion = primary.delete('banner')
    assert primary.compact() == (2, 1)
    assert primary.compact() == (2, 0)

    # The offline standby carries a newer clock for the deleted key, but its
    # frame belongs to the old epoch and is rejected before any merge.
    stale = standby.put('banner', b'resurrect')
    assert stale.tick > deletion.tick
    try:
        primary.merge_frame(Frame(1, 'standby', standby.export_frame().records))
    except ReplicationRejected as exc:
        assert exc.reason == 'wrong_epoch'
    else:
        raise AssertionError('stale frame accepted')
    try:
        primary.merge(standby.export_frame().records)
    except ReplicationRejected as exc:
        assert exc.reason == 'frame_required'
    else:
        raise AssertionError('bare records accepted')

    # Pull the primary's current snapshot.  A truncated transport must not
    # install anything; retrying the same snapshot succeeds.
    with primary.open_rebuild() as (header, records):
        snapshot = tuple(records)
    try:
        standby.install_rebuild(header, iter(snapshot[:-1]))
    except ReplicationRejected as exc:
        assert exc.reason == 'invalid_snapshot'
    else:
        raise AssertionError('truncated snapshot accepted')
    reopened = Replica(standby_path, 'standby', members=MEMBERS)
    assert reopened._epoch == 1 and reopened.get('outsider') == b'private'
    assert standby.install_rebuild(header, iter(snapshot)) == 2
    assert standby.get('outsider') is None
    assert standby.get('banner') is None
    assert standby.get('keep') == b'v'
    return 2, 1, 'wrong_epoch', 'frame_required', 'invalid_snapshot'


def repair(root):
    """One on-demand repair round, plus retry after a transport failure."""
    primary_path, standby_path = root / 'rp.db', root / 'rs.db'
    primary = Replica(primary_path, 'primary', members=MEMBERS)
    standby = Replica(standby_path, 'standby', members=MEMBERS)

    # Same body on both sites at different revisions, a source-only key, and
    # a source-side deletion.  The primary's revisions all win.
    standby.put('bundle', b'B')     # tick 1, standby
    standby.put('gone', b'g')       # tick 2, standby
    primary.put('bundle', b'B')     # tick 1, primary (loses to standby)
    primary.put('route', b'R')      # tick 2
    primary.put('bundle', b'B')     # tick 3, primary: wins, same body reused
    primary.delete('gone')          # tick 4: wins, tombstone

    fetched = []

    @contextmanager
    def open_remote():
        with primary.open_repair() as (offer, fetch):
            def counted(keys):
                fetched.append(keys)
                return fetch(keys)
            yield offer, counted

    tick, changed = standby.repair_from(open_remote)
    assert fetched == [('route',)], fetched          # only the missing body
    assert (tick, changed) == (4, 3), (tick, changed)
    assert standby.get('bundle') == b'B' and standby.get('route') == b'R'
    assert standby.get('gone') is None

    # A later source write is picked up by another on-demand round.
    primary.put('route', b'R2')
    fetched.clear()
    assert standby.repair_from(open_remote) == (5, 1)
    assert fetched == [('route',)] and standby.get('route') == b'R2'

    # An interrupted transfer imports nothing; the same factory retries.
    primary.put('extra', b'X')
    primary.put('bundle', b'B')      # a fresh source revision worth reusing
    standby.put('local', b'kept')    # a local write during the outage

    @contextmanager
    def interrupted():
        with primary.open_repair() as (offer, fetch):
            def broken(keys):
                inner = fetch(keys)

                def gen():
                    yield next(inner)          # hand over one body...
                    raise OSError('transport reset')
                return gen()
            yield offer, broken

    before = tuple(record.key for record in standby.export())
    try:
        standby.repair_from(interrupted)
    except OSError:
        pass
    else:
        raise AssertionError('transport failure expected')
    reopened = Replica(standby_path, 'standby', members=MEMBERS)
    # Nothing from the failed round landed; the local write survived.
    assert tuple(record.key for record in reopened.export()) == before
    assert reopened.get('extra') is None
    reopened.repair_from(open_remote)
    assert reopened.get('extra') == b'X' and reopened.get('local') == b'kept'
    return tick, changed


def runtime_config(root):
    """Runtime manifest: bodies missing first, activation and a live switch."""
    path = root / 'runtime.db'
    db = Replica(path, 'primary', members=MEMBERS)

    def manifest(spec):
        # spec maps an application read name to (ordinary key, body bytes).
        return json.dumps(
            {name: [key, len(body), hashlib.sha256(body).hexdigest()]
             for name, (key, body) in spec.items()},
            separators=(',', ':')).encode()

    a_renderer, a_route = b'renderer-A', b''
    a_manifest = manifest({
        'renderer': ('cfg.renderer', a_renderer),
        'route': ('cfg.route', a_route)})
    rel_a = db.publish_release((), (('runtime.manifest', a_manifest),))

    # The manifest release can win before the ordinary-key bodies arrive.
    try:
        db.activate_runtime()
    except ReplicationRejected as exc:
        assert exc.reason == 'runtime_not_ready'
    else:
        raise AssertionError('runtime_not_ready expected')
    with db.open_runtime() as (revision, read):
        assert revision is None and read('renderer') is None

    # Fill the referenced ordinary keys (empty bytes is a live body) and
    # activate the complete A version.
    db.put('cfg.renderer', a_renderer)
    db.put('cfg.route', a_route)
    assert db.activate_runtime() == (rel_a.revision, True)

    # One application view stays pinned to A across the later switch.
    old_cm = db.open_runtime()
    old_revision, old_read = old_cm.__enter__()
    assert old_revision == rel_a.revision
    assert old_read('route') == b''

    # B arrives: renderer has the same length but different bytes, and the
    # route ordinary key is deleted.  Admission refuses B; A stays servable.
    b_renderer, b_route = b'renderer-B', b'/api/v2'
    b_manifest = manifest({
        'renderer': ('cfg.renderer', b_renderer),
        'route': ('cfg.route', b_route)})
    rel_b = db.publish_release((), (('runtime.manifest', b_manifest),))
    db.delete('cfg.route')
    try:
        db.activate_runtime()
    except ReplicationRejected as exc:
        assert exc.reason == 'runtime_not_ready'
    else:
        raise AssertionError('runtime_not_ready expected')
    with db.open_runtime() as (revision, read):
        assert revision == rel_a.revision
        assert read('renderer') == a_renderer

    # Align B's bodies, then let a hand-off callback mutate one ordinary key
    # through another instance.  The final switch detects the drift and keeps A.
    db.put('cfg.renderer', b_renderer)
    db.put('cfg.route', b_route)

    def before_switch():
        other = Replica(path, 'primary', members=MEMBERS)
        other.put('cfg.renderer', b'renderer-X')
        assert old_read('renderer') == a_renderer   # the old view is complete

    try:
        db.activate_runtime(before_switch=before_switch)
    except ReplicationRejected as exc:
        assert exc.reason == 'runtime_changed'
    else:
        raise AssertionError('runtime_changed expected')
    with db.open_runtime() as (revision, read):
        assert revision == rel_a.revision
        assert read('renderer') == a_renderer

    # Bodies restored: B switches in.  The context opened before the switch
    # still reads A; a freshly opened context reads complete B.
    db.put('cfg.renderer', b_renderer)
    assert db.activate_runtime() == (rel_b.revision, True)
    assert old_read('renderer') == a_renderer
    assert old_read('route') == b''
    old_cm.__exit__(None, None, None)
    with db.open_runtime() as (revision, read):
        assert revision == rel_b.revision
        assert read('renderer') == b_renderer
        assert read('route') == b_route

    # Rewriting B's keys with identical bytes gives a no-op repeat activation.
    db.put('cfg.renderer', b_renderer)
    assert db.activate_runtime() == (rel_b.revision, False)
    return rel_a.revision, rel_b.revision


def recovery_point(root):
    """Resumable ordinary-key archive plus a selective, checked recovery."""
    path = root / 'recovery.db'
    db = Replica(path, 'primary', members=MEMBERS)
    db.put('empty', b'placeholder')
    db.put('gone', b'placeholder')
    db.put('live', b'old-live')

    archive = root / 'archive'
    transferred = []

    def after_body(digest, size):
        transferred.append(digest)
        if len(transferred) == 1:
            # A simulated transport failure leaves no completion marker; the
            # one persisted body stays reusable on the retry.
            raise OSError('transport reset')

    try:
        db.save_recovery(archive, after_body=after_body)
    except OSError:
        pass
    assert not (archive / 'manifest.json').exists()
    survivor = transferred[0]

    # The point-in-time view is fixed before the mistaken edits land.
    db.put('empty', b'')
    db.delete('gone')
    db.put('live', b'archive-live')

    retried = []
    index = db.save_recovery(
        archive, after_body=lambda digest, size: retried.append(digest))
    assert survivor not in retried          # the intact body was not resent
    assert index['version'] == 1
    assert (archive / 'manifest.json').exists()

    # Operations now drift a few keys away from the archived view.
    site = Replica(path, 'primary', members=MEMBERS)
    site.put('empty', b'mistaken')
    site.put('gone', b'mistaken')
    site.put('live', b'mistaken')
    site.put('never', b'mistaken')
    expected = {record.key: record.stamp for record in site.export()}

    # Stale expectations are rejected atomically: re-read, then re-request.
    stale = dict(expected)
    stale['live'] = (999, 'standby')
    try:
        site.recover_ordinary(archive, epoch=1, expected=stale)
    except ReplicationRejected as exc:
        assert exc.reason == 'recovery_changed'
    else:
        raise AssertionError('recovery_changed expected')

    records = site.recover_ordinary(archive, epoch=1, expected=expected)
    assert [record.key for record in records] == \
        ['empty', 'gone', 'live', 'never']
    assert site.get('empty') == b''
    assert site.get('gone') is None
    assert site.get('live') == b'archive-live'
    assert site.get('never') is None
    return len(records), len(retried)


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        assert exercise(Path(tmp)) == (2, 3, b'new')
        print('stale_update=ignored delete=2 reopened=absent replacement=3 value=new')
    with TemporaryDirectory() as tmp:
        assert rejoin(Path(tmp)) == (2, 1, 'wrong_epoch', 'frame_required', 'invalid_snapshot')
        print('compacted=2 tombstones=1 stale=wrong_epoch bare=frame_required '
              'truncated=invalid_snapshot rejoined=2 outsider=removed')
    with TemporaryDirectory() as tmp:
        assert repair(Path(tmp)) == (4, 3)
        print('repair=4/3 fetched=route then=5/1 local_kept=kept '
              'interrupted=nothing-imported retried=extra')
    with TemporaryDirectory() as tmp:
        assert runtime_config(Path(tmp)) == ((1, 'primary'), (2, 'primary'))
        print('runtime=missing->not_ready filled->A callback=runtime_changed '
              'keeps=A switched=B old_view=A new_view=B repeat=False')
    with TemporaryDirectory() as tmp:
        recovered, resent = recovery_point(Path(tmp))
        print('recovery=restored/%d retried_bodies=%d stale=recovery_changed '
              'resume=reused' % (recovered, resent))
