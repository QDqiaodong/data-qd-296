import contextlib
import os
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise, rejoin
from replica import (ConflictingStamp, Frame, Record, RebuildHeader, Replica,
                    ReplicationRejected)

MEMBERS = ('primary', 'standby')
PROJECT = str(Path(__file__).resolve().parent)


def managed(path, node, members=MEMBERS):
    return Replica(path, node, members=members)


def legacy(path, node, records=(), tick=0):
    """Create a database through the original, unmanaged contract."""
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        db.execute('CREATE TABLE IF NOT EXISTS replica '
                   '(id INTEGER PRIMARY KEY CHECK(id=1), node TEXT, tick INTEGER)')
        db.execute('INSERT OR IGNORE INTO replica VALUES (1,?,0)', (node,))
        db.execute('CREATE TABLE IF NOT EXISTS records '
                   '(key TEXT PRIMARY KEY, tick INTEGER NOT NULL, node TEXT NOT NULL, value BLOB)')
        for record in records:
            db.execute('INSERT INTO records VALUES (?,?,?,?)',
                       (record.key, record.tick, record.node, record.value))
        db.execute('UPDATE replica SET tick=?', (tick,))


def schemas(path):
    with contextlib.closing(sqlite3.connect(path)) as db:
        return sorted(row[0] for row in
                      db.execute("SELECT name FROM sqlite_master WHERE type='table'"))


def run(script, *args):
    return subprocess.run([sys.executable, '-B', str(script), *map(str, args)],
                          capture_output=True, text=True)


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

    def test_unmanaged_contract_is_unchanged(self):
        with TemporaryDirectory() as tmp:
            store = Replica(Path(tmp) / 'plain.db', 'plain')
            record = store.put('key', b'v')
            self.assertEqual(store.export(), (record,))
            self.assertEqual(store.merge([record]), 0)
            self.assertEqual(store.delete('key').tick, 2)


class AdoptionTests(unittest.TestCase):
    def test_takeover_keeps_records_identity_and_clock(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'primary.db'
            old = Replica(path, 'primary')
            before = (old.put('banner', b'old'), old.put('keep', b'k'))
            reopened = managed(path, 'primary')
            self.assertEqual(reopened.node, 'primary')
            self.assertEqual(reopened.export(), before)
            self.assertEqual(reopened.put('keep', b'k2').tick, 3)

    def test_members_must_match_on_reopen(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'primary.db'
            managed(path, 'primary')
            with self.assertRaises(ValueError):
                Replica(path, 'primary')
            with self.assertRaises(ValueError):
                managed(path, 'primary', ('primary', 'other'))
            with self.assertRaises(ValueError):
                managed(path, 'primary', ('primary', 'standby', 'third'))
            with self.assertRaises(ValueError):
                managed(path, 'primary', ('primary', 'primary'))
            with self.assertRaises(ValueError):
                managed(path, 'primary', ('other', 'primary'))
            self.assertEqual(managed(path, 'primary')._epoch, 1)

    def test_adoption_rejects_oversized_database_without_changes(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            path = tmp / 'count.db'
            legacy(path, 'primary', [Record('k%d' % i, i + 1, 'primary', b'x')
                                     for i in range(513)], tick=513)
            before = schemas(path)
            with self.assertRaises(ValueError):
                managed(path, 'primary')
            self.assertEqual(schemas(path), before)

            path = tmp / 'value.db'
            legacy(path, 'primary', [Record('k', 1, 'primary', b'v' * (256 * 1024 + 1))], tick=1)
            with self.assertRaises(ValueError):
                managed(path, 'primary')

            path = tmp / 'key.db'
            legacy(path, 'primary', [Record('k' * 129, 1, 'primary', b'x')], tick=1)
            with self.assertRaises(ValueError):
                managed(path, 'primary')

            path = tmp / 'clock.db'
            legacy(path, 'primary', [], tick=-1)
            with self.assertRaises(ValueError):
                managed(path, 'primary')

    def test_managed_write_limits_reject_without_change(self):
        with TemporaryDirectory() as tmp:
            primary = managed(Path(tmp) / 'p.db', 'primary')
            before = primary.export()
            with self.assertRaises(ValueError):
                primary.put('k', b'v' * (256 * 1024 + 1))
            with self.assertRaises(ValueError):
                primary.put('k' * 129, b'v')
            with self.assertRaises(ValueError):
                primary.put('', b'v')
            self.assertEqual(primary.export(), before)
            for i in range(512):
                primary.put('k%03d' % i, b'v')
            with self.assertRaises(ValueError):
                primary.put('extra', b'v')
            self.assertEqual(len(primary.export()), 512)


class CompactTests(unittest.TestCase):
    def test_first_acceptance_scenario(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary_path, standby_path = tmp / 'primary.db', tmp / 'standby.db'
            legacy(primary_path, 'primary', [Record('banner', 1, 'primary', b'old')], tick=1)
            legacy(standby_path, 'standby',
                   [Record('banner', 4, 'standby', b'resurrect'),
                    Record('outsider', 5, 'standby', b'x')], tick=5)
            primary = managed(primary_path, 'primary')
            standby = managed(standby_path, 'standby')

            deletion = primary.delete('banner')
            self.assertEqual(deletion.tick, 2)
            self.assertEqual(primary.compact(), (2, 1))
            self.assertEqual(primary.compact(), (2, 0))

            stale = standby.export_frame()
            self.assertEqual(stale.epoch, 1)
            before = (primary.export(), primary.export_frame())
            with self.assertRaises(ReplicationRejected) as caught:
                primary.merge_frame(stale)
            self.assertEqual(caught.exception.reason, 'wrong_epoch')
            self.assertEqual((primary.export(), primary.export_frame()), before)

            with self.assertRaises(ReplicationRejected) as caught:
                primary.merge(stale.records)
            self.assertEqual(caught.exception.reason, 'frame_required')
            self.assertEqual(primary.export(), before[0])

            reopened = managed(primary_path, 'primary')
            self.assertIsNone(reopened.get('banner'))
            self.assertIsNone(reopened.get('outsider'))
            self.assertEqual(reopened.put('keep', b'v').tick, 3)

    def test_compact_is_primary_only_and_keeps_clock_and_live_records(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = managed(tmp / 'p.db', 'primary')
            standby = managed(tmp / 's.db', 'standby')
            alive = primary.put('alive', b'v')
            dead = primary.delete('dead')
            self.assertEqual(dead.tick, 2)
            self.assertEqual(primary.compact(), (2, 1))
            self.assertEqual(primary.export(), (alive,))
            self.assertEqual(primary.put('alive', b'v2').tick, 3)
            with self.assertRaises(ReplicationRejected) as caught:
                standby.compact()
            self.assertEqual(caught.exception.reason, 'wrong_peer')
            with self.assertRaises(ReplicationRejected) as caught:
                standby.open_rebuild().__enter__()
            self.assertEqual(caught.exception.reason, 'wrong_peer')

    def test_frames_carry_epoch_and_cross_node_state(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = managed(tmp / 'p.db', 'primary')
            standby = managed(tmp / 's.db', 'standby')
            primary.put('a', b'1')
            frame = primary.export_frame()
            self.assertEqual((frame.epoch, frame.source), (1, 'primary'))
            self.assertEqual(frame.records, (Record('a', 1, 'primary', b'1'),))
            self.assertEqual(standby.merge_frame(frame), 1)
            with self.assertRaises(ReplicationRejected) as caught:
                standby.merge_frame(Frame(1, 'standby', ()))
            self.assertEqual(caught.exception.reason, 'wrong_peer')
            with self.assertRaises(ReplicationRejected) as caught:
                primary.merge_frame(Frame(1, 'primary', ()))
            self.assertEqual(caught.exception.reason, 'wrong_peer')
            with self.assertRaises(ReplicationRejected) as caught:
                primary.merge_frame(Frame(2, 'standby', ()))
            self.assertEqual(caught.exception.reason, 'wrong_epoch')
            self.assertEqual(standby.merge_frame(primary.export_frame()), 0)

    def test_old_frame_with_novel_key_is_rejected_as_a_whole(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = managed(tmp / 'p.db', 'primary')
            primary.put('a', b'1')
            primary.delete('b')
            primary.compact()
            before = (primary.export(), primary.export_frame())
            stale = Frame(1, 'standby', (Record('a', 9, 'standby', b'stale'),
                                         Record('new', 9, 'standby', b'new')))
            with self.assertRaises(ReplicationRejected) as caught:
                primary.merge_frame(stale)
            self.assertEqual(caught.exception.reason, 'wrong_epoch')
            self.assertEqual((primary.export(), primary.export_frame()), before)


class RebuildTests(unittest.TestCase):
    def _seed(self, tmp):
        primary = managed(tmp / 'p.db', 'primary')
        standby = managed(tmp / 's.db', 'standby')
        standby.put('outsider', b'old')
        standby.put('middle', b'stale')
        primary.put('first', b'aaa')
        primary.put('middle', b'B' * 20000)
        primary.put('gone', b'ggg')
        primary.delete('gone')
        self.assertEqual(primary.compact(), (2, 1))
        return primary, standby

    def test_stream_is_isolated_from_concurrent_writes(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary, _ = self._seed(tmp)
            with primary.open_rebuild() as (header, records):
                self.assertEqual((header.epoch, header.source, header.target),
                                 (2, 'primary', 'standby'))
                self.assertEqual((header.count, header.tick), (2, 4))
                first = next(records)
                writer = managed(tmp / 'p.db', 'primary')
                writer.put('middle', b'W' * 5000)
                writer.delete('gone')
                writer.put('added', b'A')
                writer.put('middle', b'X' * 300)
                rest = list(records)
                with self.assertRaises(ValueError):
                    with primary.open_rebuild():
                        writer.put('again', b'A')
            self.assertEqual(1 + len(rest), header.count)
            self.assertEqual([record.key for record in (first,) + tuple(rest)],
                             ['first', 'middle'])
            self.assertEqual((first,) + tuple(rest),
                             (Record('first', 1, 'primary', b'aaa'),
                              Record('middle', 2, 'primary', b'B' * 20000)))
            self.assertEqual(primary.get('middle'), b'X' * 300)
            self.assertEqual(primary.get('added'), b'A')
            self.assertIsNone(primary.get('gone'))

    def test_disk_budget_and_address_space_limit(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            root = tmp / 'root'
            root.mkdir()
            script = tmp / 'heavy.py'
            script.write_text(HEAVY.replace('__ROOT__', repr(str(root))
                                            ).replace('__PROJECT__', repr(PROJECT)))
            size = 240 * 1024
            seed = managed(root / 'seed.db', 'primary')
            for i in range(414):
                seed.put('k%04d' % i, i.to_bytes(4, 'big') + bytes([i % 251]) * (size - 4))
            seed.put('middle', b'M' * 1000)
            seed.put('gone', b'g')
            seed.delete('gone')
            self.assertEqual(seed.compact(), (2, 1))
            del seed
            proc = run(script)
            self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
            self.assertIn('ok', proc.stdout)

    def test_truncated_and_aborted_installs_leave_standby_untouched(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary, standby = self._seed(tmp)
            before = (standby._epoch, standby.export())
            with primary.open_rebuild() as (header, records):
                snapshot = tuple(records)
            with self.assertRaises(ReplicationRejected) as caught:
                standby.install_rebuild(header, iter(snapshot[:-1]))
            self.assertEqual(caught.exception.reason, 'invalid_snapshot')
            reopened = managed(tmp / 's.db', 'standby')
            self.assertEqual((reopened._epoch, reopened.export()), before)
            self.assertEqual(standby.install_rebuild(header, iter(snapshot)), 2)
            self.assertEqual(standby._epoch, 2)
            self.assertIsNone(standby.get('outsider'))
            self.assertEqual(standby.get('middle'), b'B' * 20000)
            self.assertIsNone(standby.get('gone'))
            with self.assertRaises(ReplicationRejected) as caught:
                standby.install_rebuild(header, iter(snapshot))
            self.assertEqual(caught.exception.reason, 'wrong_epoch')

    def test_install_rejects_bad_headers_and_payloads(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary, standby = self._seed(tmp)
            before = (standby._epoch, standby.export())
            with primary.open_rebuild() as (header, records):
                snapshot = tuple(records)
            cases = [
                (RebuildHeader(2, 'standby', 'standby', 0, 0), ()),
                (RebuildHeader(2, 'primary', 'primary', 0, 0), ()),
                (RebuildHeader(2, 'primary', 'standby', 3, 4), snapshot),
                (RebuildHeader(2, 'primary', 'standby', 2, 0), snapshot),
                (RebuildHeader(2, 'primary', 'standby', 2, 4),
                 (Record('z', 1, 'primary', b'z'), Record('a', 1, 'primary', b'a'))),
                (header, (Record('a', 9, 'primary', b'a'),)),
                (header, (('a', 1, 'primary', b'a'),)),
                (header, (Record('dup', 1, 'primary', b'a'),
                          Record('dup', 2, 'primary', b'b'))),
            ]
            for bad_header, payload in cases:
                with self.assertRaises(ReplicationRejected) as caught:
                    standby.install_rebuild(bad_header, iter(payload))
                self.assertIn(caught.exception.reason,
                              ('wrong_peer', 'wrong_epoch', 'invalid_snapshot'))
            self.assertEqual((standby._epoch, standby.export()), before)

    def test_transport_oserror_is_propagated_and_transaction_rolled_back(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary, standby = self._seed(tmp)
            before = (standby._epoch, standby.export())
            with primary.open_rebuild() as (header, records):
                snapshot = tuple(records)

            def broken():
                yield snapshot[0]
                raise OSError('transport failed')

            with self.assertRaises(OSError):
                standby.install_rebuild(header, broken())
            reopened = managed(tmp / 's.db', 'standby')
            self.assertEqual((reopened._epoch, reopened.export()), before)

    def test_aborted_install_process_keeps_previous_state(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary, standby = self._seed(tmp)
            before = (standby._epoch, standby.export())
            script = tmp / 'install.py'
            script.write_text(INSTALL.replace('__PROJECT__', repr(PROJECT)))
            proc = run(script, tmp, 'exit')
            self.assertEqual(proc.returncode, 9)
            reopened = managed(tmp / 's.db', 'standby')
            self.assertEqual((reopened._epoch, reopened.export()), before)
            proc = run(script, tmp, 'full')
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout.strip(), '2')
            reopened = managed(tmp / 's.db', 'standby')
            self.assertEqual(reopened._epoch, 2)
            self.assertEqual(tuple(record.key for record in reopened.export()),
                             ('first', 'middle'))
            self.assertIsNone(reopened.get('outsider'))

    def test_empty_snapshot_install_and_resume(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = managed(tmp / 'p.db', 'primary')
            standby = managed(tmp / 's.db', 'standby')
            standby.put('stale', b'x')
            primary.delete('gone')
            self.assertEqual(primary.compact(), (2, 1))
            with primary.open_rebuild() as (header, records):
                self.assertEqual((header.count, header.tick), (0, 1))
                self.assertEqual(standby.install_rebuild(header, records), 2)
            reopened = managed(tmp / 's.db', 'standby')
            self.assertEqual(reopened.export(), ())
            self.assertEqual(reopened.put('new', b'1').tick, 2)
            with self.assertRaises(ReplicationRejected) as caught:
                reopened.install_rebuild(header, iter(()))
            self.assertEqual(caught.exception.reason, 'wrong_epoch')

    def test_standby_joins_and_merges_in_new_epoch(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary, standby = self._seed(tmp)
            with primary.open_rebuild() as (header, records):
                self.assertEqual(standby.install_rebuild(header, records), 2)
            local = standby.put('slocal', b's')
            self.assertEqual(local.tick, header.tick + 1)
            primary.put('later', b'L')
            primary.put('middle', b'new')
            self.assertEqual(standby.merge_frame(primary.export_frame()), 2)
            self.assertEqual(standby.get('later'), b'L')
            self.assertEqual(standby.get('middle'), b'new')
            self.assertEqual(primary.merge_frame(standby.export_frame()), 1)
            self.assertEqual(primary.get('slocal'), b's')
            with self.assertRaises(ReplicationRejected) as caught:
                standby.merge_frame(Frame(1, 'primary', ()))
            self.assertEqual(caught.exception.reason, 'wrong_epoch')
            primary.delete('later')
            self.assertEqual(primary.compact(), (3, 1))
            with primary.open_rebuild() as (new_header, new_records):
                self.assertEqual(standby.install_rebuild(new_header, new_records), 3)
            with self.assertRaises(ReplicationRejected) as caught:
                standby.install_rebuild(header, iter((Record('x', 1, 'primary', b'x'),)))
            self.assertEqual(caught.exception.reason, 'wrong_epoch')
            self.assertEqual(standby.get('slocal'), b's')
            self.assertEqual(standby.get('first'), b'aaa')

    def test_conflicting_same_epoch_frame_rolls_back_batch_and_clock(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary, standby = self._seed(tmp)
            with primary.open_rebuild() as (header, records):
                self.assertEqual(standby.install_rebuild(header, records), 2)
            current = primary.put('conflict', b'current')
            self.assertEqual(standby.merge_frame(primary.export_frame()), 1)
            before = (standby.export(), standby._epoch)
            frame = Frame(2, 'primary', (Record('extra', 12, 'primary', b'extra'),
                                         Record('conflict', current.tick, 'primary', b'different')))
            with self.assertRaises(ConflictingStamp):
                standby.merge_frame(frame)
            self.assertEqual((standby.export(), standby._epoch), before)
            probe = standby.put('probe', b'p')
            self.assertEqual(probe.tick, current.tick + 1)  # clock was not advanced to 12
            self.assertEqual(set(record.key for record in standby.export()),
                             {'first', 'middle', 'conflict', 'probe'})


HEAVY = '''\
import os, resource, sys
sys.path.insert(0, __PROJECT__)
from replica import Replica
root = __ROOT__
limit = 72 * 1024 * 1024
resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
def used():
    return sum(os.path.getsize(os.path.join(root, n)) for n in os.listdir(root))
p = Replica(os.path.join(root, 'seed.db'), 'primary', members=('primary', 'standby'))
s = Replica(os.path.join(root, 's.db'), 'standby', members=('primary', 'standby'))
base = used()
with p.open_rebuild() as (header, records):
    first = next(records)
    writer = Replica(os.path.join(root, 'seed.db'), 'primary', members=('primary', 'standby'))
    writer.put('middle', b'W' * 200000)   # large overwrite
    writer.put('middle', b'X' * 5000)     # second overwrite
    writer.delete('gone')                 # non-null tombstone
    writer.put('added', b'A')
    peak = used()
    count = 1
    keys = [first.key]
    middle = first
    for record in records:
        count += 1
        keys.append(record.key)
        if record.key == 'middle':
            middle = record
extra = max(peak, used()) - base
assert count == header.count, (count, header.count)
assert keys[0] == 'k0000'
assert 'added' not in keys, keys
assert 'gone' not in keys, keys
assert middle.value == b'M' * 1000, middle.value[:8]
assert extra <= 12 * 1024 * 1024, extra
assert p.get('middle') == b'X' * 5000
assert p.get('added') == b'A'
assert p.get('gone') is None
print('ok', count, extra)
'''


INSTALL = '''\
import os, sys
sys.path.insert(0, __PROJECT__)
from replica import Replica
root, mode = sys.argv[1], sys.argv[2]
p = Replica(os.path.join(root, 'p.db'), 'primary', members=('primary', 'standby'))
s = Replica(os.path.join(root, 's.db'), 'standby', members=('primary', 'standby'))
with p.open_rebuild() as (h, it):
    if mode == 'exit':
        def broken():
            yield next(it)
            os._exit(9)
        s.install_rebuild(h, broken())
    else:
        print(s.install_rebuild(h, it))
'''


if __name__ == '__main__':
    unittest.main()
