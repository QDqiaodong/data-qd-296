import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from replica import ConflictingStamp, Record, Replica


class ReplicaTests(unittest.TestCase):
    def test_offline_copy_cannot_resurrect_deletion(self):
        with TemporaryDirectory() as tmp:
            self.assertEqual(exercise(Path(tmp)), (2, 3, b'new'))

    def test_merge_rolls_back_on_same_stamp_conflict(self):
        with TemporaryDirectory() as tmp:
            store = Replica(Path(tmp) / 'left.db', 'left')
            old = store.put('key', b'current')
            with self.assertRaises(ConflictingStamp):
                store.merge([Record('spare', 12, 'right', b'spare'),
                             Record('key', old.tick, old.node, b'different')])
            self.assertEqual(store.export(), (old,))
            self.assertEqual(store.delete('key').tick, 2)

    def test_equal_logical_ticks_converge_using_node_identity(self):
        with TemporaryDirectory() as tmp:
            left = Replica(Path(tmp) / 'a.db', 'a')
            right = Replica(Path(tmp) / 'b.db', 'b')
            left.put('key', b'left')
            winner = right.put('key', b'')
            self.assertEqual(left.merge(right.export()), 1)
            self.assertEqual(right.merge(left.export()), 0)
            self.assertEqual(left.export(), (winner,))
            self.assertEqual(right.get('key'), b'')
