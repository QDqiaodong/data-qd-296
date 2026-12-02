from pathlib import Path
from tempfile import TemporaryDirectory

from replica import Replica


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


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        assert exercise(Path(tmp)) == (2, 3, b'new')
        print('stale_update=ignored delete=2 reopened=absent replacement=3 value=new')
