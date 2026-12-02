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


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        assert exercise(Path(tmp)) == (2, 3, b'new')
        print('stale_update=ignored delete=2 reopened=absent replacement=3 value=new')
    with TemporaryDirectory() as tmp:
        assert rejoin(Path(tmp)) == (2, 1, 'wrong_epoch', 'frame_required', 'invalid_snapshot')
        print('compacted=2 tombstones=1 stale=wrong_epoch bare=frame_required '
              'truncated=invalid_snapshot rejoined=2 outsider=removed')
