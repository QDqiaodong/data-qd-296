import hashlib
import json
import os
import resource
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from replica import (Frame, Record, Replica, ReplicationRejected)

MEMBERS = ('primary', 'standby')
PROJECT = str(Path(__file__).resolve().parent)
BODY = 256 * 1024


def seed(path, node, records, clock=None):
    """Create a managed database with an exact committed record view."""
    Replica(path, node, members=MEMBERS)
    with sqlite3.connect(path) as db, db:
        db.execute('DELETE FROM records')
        db.executemany('INSERT INTO records VALUES (?,?,?,?)',
                       [(r.key, r.tick, r.node, r.value) for r in records])
        if clock is None:
            clock = max([r.tick for r in records] + [0])
        db.execute('UPDATE replica SET tick=? WHERE id=1', (clock,))
    return Replica(path, node, members=MEMBERS)


def digest_of(value):
    return hashlib.sha256(value).hexdigest()


def dir_bytes(path):
    """Sum of actual file bytes below one directory (including WAL/temp)."""
    total = 0
    for root, _dirs, names in os.walk(path):
        for name in names:
            full = os.path.join(root, name)
            try:
                total += os.path.getsize(full)
            except OSError:
                pass
    return total


def run_script(script, *args):
    return subprocess.run(
        [sys.executable, '-I', '-B', str(script), *map(str, args)],
        capture_output=True, text=True)


class SaveRecoveryTests(unittest.TestCase):
    def test_manifest_index_matches_one_committed_view_with_dedup(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            shared = b'shared-body'
            db = seed(tmp / 'p.db', 'primary', [
                Record('alpha', 1, 'primary', b'AAA'),
                Record('dup1', 2, 'primary', shared),
                Record('dup2', 3, 'primary', shared),
                Record('gone', 4, 'primary', None),
                Record('zeta', 5, 'primary', b''),
            ], clock=5)
            archive = tmp / 'recovery'
            callbacks = []
            index = db.save_recovery(archive,
                                     after_body=lambda d, s: callbacks.append((d, s)))

            with open(archive / 'manifest.json', encoding='utf-8') as fh:
                on_disk = json.load(fh)
            self.assertEqual(on_disk, index)
            self.assertEqual(index['version'], 1)
            self.assertEqual(index['members'], list(MEMBERS))
            self.assertEqual(index['source'], 'primary')
            self.assertEqual(index['epoch'], 1)
            self.assertEqual(index['tick'], 5)
            self.assertEqual([entry[0] for entry in index['entries']],
                             ['alpha', 'dup1', 'dup2', 'gone', 'zeta'])
            self.assertEqual(index['entries'][3], ['gone', 4, 'primary', None, None])
            self.assertEqual(index['entries'][4][3:], [0, digest_of(b'')])
            # One distinct body per digest: the shared body occupies one file.
            body_names = sorted(os.listdir(archive / 'bodies'))
            expected_digests = sorted(
                digest_of(v) for v in (b'AAA', shared, b''))
            self.assertEqual(body_names, expected_digests)
            self.assertEqual(sorted(callbacks),
                             sorted((d, s) for d, s in
                                    ((digest_of(b'AAA'), 3),
                                     (digest_of(shared), len(shared)),
                                     (digest_of(b''), 0))))
            self.assertEqual((archive / 'bodies' / digest_of(shared)).read_bytes(),
                             shared)

    def test_completed_archive_is_returned_unchanged_without_callbacks(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = seed(tmp / 'p.db', 'primary',
                      [Record('a', 1, 'primary', b'A')], clock=1)
            archive = tmp / 'recovery'
            first = db.save_recovery(archive, after_body=lambda d, s: None)
            before = dir_bytes(archive)
            # The source changes, but the completed recovery point is frozen.
            db.put('a', b'CHANGED')
            db.put('b', b'B')
            calls = []
            again = db.save_recovery(archive,
                                     after_body=lambda d, s: calls.append(d))
            self.assertEqual(again, first)
            self.assertEqual(calls, [])
            self.assertEqual(dir_bytes(archive), before)
            with open(archive / 'manifest.json', encoding='utf-8') as fh:
                self.assertEqual(json.load(fh), first)

    def test_completed_but_corrupted_archive_is_recovery_invalid(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = seed(tmp / 'p.db', 'primary',
                      [Record('a', 1, 'primary', b'A')], clock=1)
            archive = tmp / 'recovery'
            db.save_recovery(archive)
            body = archive / 'bodies' / digest_of(b'A')
            body.write_bytes(b'CORRUPT')
            with self.assertRaises(ReplicationRejected) as caught:
                db.save_recovery(archive)
            self.assertEqual(caught.exception.reason, 'recovery_invalid')
            (archive / 'manifest.json').unlink()
            with self.assertRaises(ReplicationRejected) as caught:
                Replica(tmp / 's.db', 'standby',
                        members=MEMBERS).recover_ordinary(
                    archive, epoch=1, expected={'a': (1, 'primary')})
            self.assertEqual(caught.exception.reason, 'recovery_incomplete')

    def test_identity_mismatch_is_wrong_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary',
                           [Record('a', 1, 'primary', b'A')], clock=1)
            archive = tmp / 'recovery'
            primary.save_recovery(archive)
            standby = Replica(tmp / 's.db', 'standby', members=MEMBERS)
            with self.assertRaises(ReplicationRejected) as caught:
                standby.recover_ordinary(
                    archive, epoch=1, expected={'a': None})
            self.assertEqual(caught.exception.reason, 'recovery_wrong_source')
            with self.assertRaises(ReplicationRejected) as caught:
                standby.save_recovery(archive)
            self.assertEqual(caught.exception.reason, 'recovery_wrong_source')

    def test_interrupted_save_has_no_completion_marker_and_resumes(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
            db.put('a', b'A')
            db.put('b', b'B')
            archive = tmp / 'recovery'
            confirmed = []

            def callback(digest, size):
                confirmed.append(digest)
                if len(confirmed) == 1:
                    raise OSError('transport reset')

            with self.assertRaises(OSError):
                db.save_recovery(archive, after_body=callback)
            self.assertFalse((archive / 'manifest.json').exists())
            # The one fully persisted body survived and is readable already.
            self.assertEqual(len(os.listdir(archive / 'bodies')), 1)
            survivor = confirmed[0]
            self.assertTrue((archive / 'bodies' / survivor).exists())
            # Resume: the surviving body is verified and reused, no callback
            # fires for it again.
            seen = []
            index = db.save_recovery(
                archive, after_body=lambda d, s: seen.append(d))
            self.assertNotIn(survivor, seen)
            self.assertEqual(len(seen), 1)
            self.assertEqual([e[0] for e in index['entries']], ['a', 'b'])
            self.assertEqual(
                sorted(os.listdir(archive / 'bodies')),
                sorted([digest_of(b'A'), digest_of(b'B')]))

    def test_corrupt_existing_body_is_repaired_on_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
            db.put('a', b'A')
            archive = tmp / 'recovery'
            confirmed = []
            with self.assertRaises(OSError):
                db.save_recovery(
                    archive,
                    after_body=lambda d, s: (confirmed.append(d),
                                             (_ for _ in ()).throw(
                                                 OSError('stop'))))
            self.assertEqual(len(confirmed), 1)
            target = archive / 'bodies' / confirmed[0]
            target.write_bytes(b'X' * 16)
            calls = []
            index = db.save_recovery(
                archive, after_body=lambda d, s: calls.append(d))
            self.assertEqual(calls, [confirmed[0]])
            self.assertEqual(target.read_bytes(), b'A')
            self.assertEqual(index['entries'][0][4], digest_of(b'A'))

    def test_retry_chooses_a_fresh_view_and_discards_stale_bodies(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
            first = db.put('keep', b'K')
            dropped = db.put('drop', b'D')
            archive = tmp / 'recovery'
            seen = []
            with self.assertRaises(OSError):
                db.save_recovery(
                    archive,
                    after_body=lambda d, s: (seen.append(d),
                                             (_ for _ in ()).throw(
                                                 OSError('stop'))))
            self.assertEqual(len(seen), 1)
            # A fresh committed view tombstones one key and adds another body.
            db.delete('drop')
            db.put('new', b'N')
            index = db.save_recovery(archive)
            self.assertEqual([e[0] for e in index['entries']],
                             ['drop', 'keep', 'new'])
            # The dropped key is a tombstone with no body reference.
            drop_entry = [e for e in index['entries']
                          if e[0] == 'drop'][0]
            self.assertEqual(drop_entry[3:], [None, None])
            # No leftover body from the abandoned first view.
            self.assertEqual(
                sorted(os.listdir(archive / 'bodies')),
                sorted((digest_of(b'K'), digest_of(b'N'))))
            with open(archive / 'manifest.json', encoding='utf-8') as fh:
                self.assertEqual(json.load(fh), index)

    def test_concurrent_instance_writes_succeed_while_archiving(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            path = tmp / 'p.db'
            db = Replica(path, 'primary', members=MEMBERS)
            db.put('a', b'A')
            archive = tmp / 'recovery'
            observed = {}

            def callback(digest, size):
                # An independent instance writes through while the save runs.
                other = Replica(path, 'primary', members=MEMBERS)
                observed['record'] = other.put('b', b'B')
                observed['value'] = Replica(
                    path, 'primary', members=MEMBERS).get('b')

            index = db.save_recovery(archive, after_body=callback)
            self.assertEqual(observed['value'], b'B')
            # The fixed view never includes the write that landed mid-save.
            self.assertEqual([e[0] for e in index['entries']], ['a'])
            reopened = Replica(path, 'primary', members=MEMBERS)
            self.assertEqual(reopened.get('b'), b'B')

    def test_only_one_unfinished_save_per_source_and_per_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            path = tmp / 'p.db'
            db = Replica(path, 'primary', members=MEMBERS)
            db.put('a', b'A' * 1000)
            archive = tmp / 'recovery'
            entered = threading.Event()
            release = threading.Event()
            outcome = {}

            def worker():
                def cb(digest, size):
                    entered.set()
                    release.wait(10)
                try:
                    db.save_recovery(archive, after_body=cb)
                except BaseException as exc:  # pragma: no cover
                    outcome['error'] = exc

            thread = threading.Thread(target=worker)
            thread.start()
            self.assertTrue(entered.wait(10))
            other = Replica(path, 'primary', members=MEMBERS)
            with self.assertRaises(ValueError):
                other.save_recovery(archive)
            with self.assertRaises(ValueError):
                other.save_recovery(tmp / 'other-recovery')
            release.set()
            thread.join(10)
            self.assertFalse(thread.is_alive())
            self.assertNotIn('error', outcome)
            # Once completed, another directory can start.
            other.save_recovery(tmp / 'second')

    def test_unmanaged_replica_rejects_recovery_entry_points(self):
        with tempfile.TemporaryDirectory() as tmp:
            plain = Replica(Path(tmp) / 'plain.db', 'solo')
            with self.assertRaises(ValueError):
                plain.save_recovery(Path(tmp) / 'arch')
            with self.assertRaises(ValueError):
                plain.recover_ordinary(
                    Path(tmp) / 'arch', epoch=1, expected={'k': None})

    def test_callback_can_read_persisted_body_before_manifest_exists(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
            db.put('a', b'A')
            archive = tmp / 'recovery'

            def callback(digest, size):
                self.assertFalse((archive / 'manifest.json').exists())
                self.assertEqual(
                    (archive / 'bodies' / digest).read_bytes(), b'A')

            db.save_recovery(archive, after_body=callback)


class RecoverOrdinaryTests(unittest.TestCase):
    def _archive(self, tmp, records, clock):
        source = seed(tmp / 'p.db', 'primary', records, clock=clock)
        archive = tmp / 'recovery'
        source.save_recovery(archive)
        return source, archive

    def test_acceptance_two_full_selective_recovery_flow(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            target_path = tmp / 't.db'
            live_body = b'archive-live-body'
            _source, archive = self._archive(tmp, [
                Record('empty', 2, 'primary', b''),
                Record('gone', 3, 'primary', None),
                Record('live', 4, 'primary', live_body),
            ], clock=4)

            target = Replica(target_path, 'primary', members=MEMBERS)
            target.put('empty', b'not-empty')
            target.put('gone', b'still-here')
            target.put('live', b'wrong-body')
            target.put('never', b'should-vanish')
            expected = {r.key: r.stamp for r in target.export()}

            # First attempt: an independent instance rewrites one key with the
            # same live bytes inside before_apply, so its revision changes.
            def before_apply():
                other = Replica(target_path, 'primary', members=MEMBERS)
                other.put('live', b'wrong-body')

            with self.assertRaises(ReplicationRejected) as caught:
                target.recover_ordinary(
                    archive, epoch=1, expected=expected,
                    before_apply=before_apply)
            self.assertEqual(caught.exception.reason, 'recovery_changed')
            reopened = Replica(target_path, 'primary', members=MEMBERS)
            self.assertEqual(reopened.get('live'), b'wrong-body')
            self.assertEqual(reopened.get('empty'), b'not-empty')

            # A required archive body is then corrupted.  Reopening and
            # re-requesting with the freshly observed revisions must fail
            # recovery_invalid without moving the clock or the data.
            (archive / 'bodies' / digest_of(live_body)).write_bytes(b'BROKEN')
            fresh_expected = {r.key: r.stamp for r in reopened.export()}
            with self.assertRaises(ReplicationRejected) as caught:
                reopened.recover_ordinary(
                    archive, epoch=1, expected=fresh_expected)
            self.assertEqual(caught.exception.reason, 'recovery_invalid')
            again = Replica(target_path, 'primary', members=MEMBERS)
            self.assertEqual(again.get('live'), b'wrong-body')
            self.assertEqual(again.put('probe', b'p').tick, 6)

            # Repair the archive body; the selective recovery now succeeds.
            (archive / 'bodies' / digest_of(live_body)).write_bytes(live_body)
            re_expected = {r.key: r.stamp for r in again.export()
                           if r.key != 'probe'}
            records = again.recover_ordinary(
                archive, epoch=1, expected=re_expected)
            self.assertEqual([r.key for r in records],
                             ['empty', 'gone', 'live', 'never'])
            self.assertEqual([r.tick for r in records], [7, 8, 9, 10])
            self.assertEqual(again.get('empty'), b'')
            self.assertIsNone(again.get('gone'))
            self.assertEqual(again.get('live'), live_body)
            self.assertIsNone(again.get('never'))
            # Reopen and same-epoch frame exchange observe identical state.
            final = Replica(target_path, 'primary', members=MEMBERS)
            self.assertEqual(final.get('empty'), b'')
            self.assertIsNone(final.get('gone'))
            self.assertEqual(final.get('live'), live_body)
            self.assertIsNone(final.get('never'))
            standby = Replica(tmp / 's.db', 'standby', members=MEMBERS)
            # Four recovered keys plus the untouched probe record.
            self.assertEqual(standby.merge_frame(final.export_frame()), 5)
            self.assertEqual(standby.get('live'), live_body)
            self.assertIsNone(standby.get('never'))
            self.assertEqual(standby.get('probe'), b'p')

    def test_empty_tombstone_absent_and_live_body_semantics(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            live_body = b'live-body'
            _source, archive = self._archive(tmp, [
                Record('empty', 2, 'primary', b''),
                Record('gone', 3, 'primary', None),
                Record('live', 4, 'primary', live_body),
            ], clock=4)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            target.put('empty', b'x')
            target.put('gone', b'g')
            target.put('live', b'old')
            target.put('never', b'n')
            expected = {r.key: r.stamp for r in target.export()}
            records = target.recover_ordinary(
                archive, epoch=1, expected=expected)
            self.assertEqual([r.key for r in records],
                             ['empty', 'gone', 'live', 'never'])
            self.assertEqual(target.get('empty'), b'')
            self.assertIsNone(target.get('gone'))
            self.assertEqual(target.get('live'), live_body)
            self.assertIsNone(target.get('never'))
            stamps = [r.tick for r in records]
            self.assertEqual(stamps, [5, 6, 7, 8])
            self.assertTrue(all(r.node == 'primary' for r in records))
            self.assertEqual(records[2].value, live_body)

    def test_tombstone_has_a_version_distinct_from_absence(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            _source, archive = self._archive(tmp, [
                Record('gone', 2, 'primary', None),
                Record('keep', 1, 'primary', b'k'),
            ], clock=2)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            target.put('gone', b'live-again')
            target.put('keep', b'k')
            expected = {r.key: r.stamp for r in target.export()}
            records = target.recover_ordinary(
                archive, epoch=1, expected=expected)
            self.assertEqual([r.key for r in records], ['gone'])
            self.assertIsNone(records[0].value)
            self.assertIsNone(target.get('gone'))
            self.assertEqual(target.get('keep'), b'k')

            # A present tombstone carries its own revision; expecting absence
            # (None) for it is a changed-site rejection.
            t2 = Replica(tmp / 't2.db', 'primary', members=MEMBERS)
            t2.delete('gone')
            with self.assertRaises(ReplicationRejected) as caught:
                t2.recover_ordinary(
                    archive, epoch=1, expected={'gone': None})
            self.assertEqual(caught.exception.reason, 'recovery_changed')
            stamp = next(r.stamp for r in t2.export() if r.key == 'gone')
            self.assertEqual(
                t2.recover_ordinary(
                    archive, epoch=1, expected={'gone': stamp}), ())
            # The ordinary clock was not consumed by the no-op recovery.
            self.assertEqual(t2.put('probe', b'p').tick, 2)

    def test_no_change_returns_empty_tuple_and_keeps_clock(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            live_body = b'live-body'
            _source, archive = self._archive(tmp, [
                Record('live', 4, 'primary', live_body),
                Record('gone', 3, 'primary', None),
            ], clock=4)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            target.put('live', live_body)
            target.put('gone', b'g')
            target.delete('gone')
            before = target.export()
            expected = {r.key: r.stamp for r in before}
            result = target.recover_ordinary(
                archive, epoch=1, expected=expected)
            self.assertEqual(result, ())
            self.assertEqual(target.export(), before)
            self.assertEqual(target.put('probe', b'p').tick,
                             max(r.tick for r in before) + 1)

    def test_expected_version_mismatch_rejects_whole_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            _source, archive = self._archive(tmp, [
                Record('a', 1, 'primary', b'A'),
                Record('b', 2, 'primary', b'B'),
            ], clock=2)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            target.put('a', b'cur-a')
            target.put('b', b'cur-b')
            before = target.export()
            stale = {r.key: r.stamp for r in before}
            stale['b'] = (99, 'standby')
            with self.assertRaises(ReplicationRejected) as caught:
                target.recover_ordinary(archive, epoch=1, expected=stale)
            self.assertEqual(caught.exception.reason, 'recovery_changed')
            self.assertEqual(target.export(), before)
            # The clock was not consumed.
            self.assertEqual(target.put('probe', b'p').tick, 3)

    def test_callback_drift_is_recovery_changed_without_partial_backfill(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            path = tmp / 't.db'
            _source, archive = self._archive(tmp, [
                Record('a', 1, 'primary', b'A'),
                Record('b', 2, 'primary', b'B'),
            ], clock=2)
            target = Replica(path, 'primary', members=MEMBERS)
            target.put('a', b'cur-a')
            target.put('b', b'cur-b')
            expected = {r.key: r.stamp for r in target.export()}

            def before_apply():
                other = Replica(path, 'primary', members=MEMBERS)
                # Rewrite one key with identical live bytes: the body would
                # not change, but its observed revision now differs.
                other.put('a', b'cur-a')

            with self.assertRaises(ReplicationRejected) as caught:
                target.recover_ordinary(
                    archive, epoch=1, expected=expected,
                    before_apply=before_apply)
            self.assertEqual(caught.exception.reason, 'recovery_changed')
            reopened = Replica(path, 'primary', members=MEMBERS)
            # Both keys keep their pre-recovery content; nothing backfilled.
            self.assertEqual(reopened.get('a'), b'cur-a')
            self.assertEqual(reopened.get('b'), b'cur-b')
            self.assertEqual(reopened.put('probe', b'p').tick, 4)

    def test_broken_required_body_is_recovery_invalid_and_leaves_store_intact(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            path = tmp / 't.db'
            _source, archive = self._archive(tmp, [
                Record('a', 1, 'primary', b'A'),
                Record('b', 2, 'primary', b'B'),
            ], clock=2)
            target = Replica(path, 'primary', members=MEMBERS)
            target.put('a', b'cur-a')
            target.put('b', b'cur-b')
            before = target.export()
            expected = {r.key: r.stamp for r in before}
            (archive / 'bodies' / digest_of(b'A')).write_bytes(b'BAD')
            with self.assertRaises(ReplicationRejected) as caught:
                target.recover_ordinary(archive, epoch=1, expected=expected)
            self.assertEqual(caught.exception.reason, 'recovery_invalid')
            reopened = Replica(path, 'primary', members=MEMBERS)
            self.assertEqual(reopened.export(), before)
            self.assertEqual(reopened.put('probe', b'p').tick, 3)

    def test_epoch_rules_inside_atomic_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            source_path = tmp / 'p.db'
            source = Replica(source_path, 'primary', members=MEMBERS)
            source.put('a', b'A')
            source.delete('gone')
            source.compact()                      # epoch 2
            archive = tmp / 'recovery'
            source.save_recovery(archive)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            target.put('a', b'old')
            expected = {r.key: r.stamp for r in target.export()}
            # A caller claiming an epoch behind the live store is rejected.
            with self.assertRaises(ReplicationRejected) as caught:
                target.recover_ordinary(
                    archive, epoch=1, expected=expected)
            self.assertEqual(caught.exception.reason, 'recovery_wrong_epoch')
            # An older archive epoch is fine when the argument names the live
            # epoch: build an epoch-1 archive for that case.
            first = Replica(tmp / 'p1.db', 'primary', members=MEMBERS)
            first.put('a', b'A')
            old_archive = tmp / 'old-recovery'
            first.save_recovery(old_archive)
            target.recover_ordinary(
                old_archive, epoch=1, expected=expected)
            self.assertEqual(target.get('a'), b'A')

    def test_future_archive_epoch_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            source = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
            source.put('a', b'A')
            source.delete('gone')
            source.compact()                      # epoch 2
            archive = tmp / 'recovery'
            source.save_recovery(archive)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            target.put('a', b'old')
            expected = {r.key: r.stamp for r in target.export()}
            with self.assertRaises(ReplicationRejected) as caught:
                target.recover_ordinary(
                    archive, epoch=1, expected=expected)
            self.assertEqual(caught.exception.reason, 'recovery_wrong_epoch')

    def test_successful_recovery_survives_reopen_and_frame_sync(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            live_body = b'frame-body'
            source, archive = self._archive(tmp, [
                Record('live', 4, 'primary', live_body),
                Record('gone', 3, 'primary', None),
            ], clock=4)
            target_path = tmp / 't.db'
            target = Replica(target_path, 'primary', members=MEMBERS)
            target.put('live', b'old')
            target.put('gone', b'g')
            expected = {r.key: r.stamp for r in target.export()}
            records = target.recover_ordinary(
                archive, epoch=1, expected=expected)
            self.assertEqual(len(records), 2)
            reopened = Replica(target_path, 'primary', members=MEMBERS)
            self.assertEqual(reopened.get('live'), live_body)
            self.assertIsNone(reopened.get('gone'))
            # The new local records exchange through the ordinary frame API.
            standby = Replica(tmp / 's.db', 'standby', members=MEMBERS)
            self.assertEqual(standby.merge_frame(reopened.export_frame()), 2)
            self.assertEqual(standby.get('live'), live_body)
            self.assertIsNone(standby.get('gone'))

    def test_recovery_preserves_releases_and_enabled_runtime(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db_path = tmp / 'p.db'
            db = Replica(db_path, 'primary', members=MEMBERS)
            rel = db.publish_release((), (('quota', b'q0'),))
            db.put('cfg', b'cfg-body')
            cfg_body = b'cfg-body'
            manifest = json.dumps(
                {'n': ['cfg', len(cfg_body), digest_of(cfg_body)]},
                separators=(',', ':')).encode()
            db.publish_release((), (('runtime.manifest', manifest),))
            revision, changed = db.activate_runtime()
            self.assertTrue(changed)
            # Archive the ordinary keys, then drift the target key.
            archive = tmp / 'recovery'
            db.save_recovery(archive)
            db.put('cfg', b'drifted')
            expected = {r.key: r.stamp for r in db.export()}
            db.recover_ordinary(archive, epoch=1, expected=expected)
            self.assertEqual(db.get('cfg'), b'cfg-body')
            # Releases and the enabled runtime keep their original contract.
            self.assertEqual(
                db.read_release(('quota',))['quota'], (rel.revision, b'q0'))
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, revision)
                self.assertEqual(read('n'), b'cfg-body')

    def test_invalid_expected_arguments_raise_value_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            source, archive = self._archive(tmp,
                                            [Record('a', 1, 'primary', b'A')], 1)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            with self.assertRaises(ValueError):
                target.recover_ordinary(archive, epoch=1, expected={})
            with self.assertRaises(ValueError):
                target.recover_ordinary(
                    archive, epoch=1,
                    expected={'k%02d' % i: None for i in range(33)})
            with self.assertRaises(ValueError):
                target.recover_ordinary(
                    archive, epoch=1, expected={'': None})
            with self.assertRaises(ValueError):
                target.recover_ordinary(
                    archive, epoch=1, expected={'a': (0, 'primary')})
            with self.assertRaises(ValueError):
                target.recover_ordinary(
                    archive, epoch=0, expected={'a': None})
            with self.assertRaises(TypeError):
                target.recover_ordinary(
                    archive, epoch=1, expected={'a': None},
                    before_apply='not-callable')

    def test_callback_oserror_propagates_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            db = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
            db.put('a', b'A')
            archive = tmp / 'recovery'

            def cb(digest, size):
                raise OSError('disk full')

            with self.assertRaises(OSError):
                db.save_recovery(archive, after_body=cb)
            self.assertFalse((archive / 'manifest.json').exists())

            db.save_recovery(archive)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            target.put('a', b'old')
            expected = {r.key: r.stamp for r in target.export()}

            def before_apply_oserror():
                raise OSError('disk full')

            with self.assertRaises(OSError):
                target.recover_ordinary(
                    archive, epoch=1, expected=expected,
                    before_apply=before_apply_oserror)
            self.assertEqual(target.get('a'), b'old')

    def test_recovery_respects_record_limit_and_clock_in_one_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            # 512 live archive entries; a nearly full target can only add a
            # bounded number, and the whole batch must refuse rather than
            # partially backfill.
            records = [Record('k%03d' % i, i + 1, 'primary',
                              bytes([i % 256])) for i in range(512)]
            source, archive = self._archive(tmp, records, clock=512)
            target = Replica(tmp / 't.db', 'primary', members=MEMBERS)
            for i in range(510):
                target.put('local%03d' % i, b'x')
            expected = {'k%03d' % i: None for i in range(512)}
            with self.assertRaises(ValueError):
                target.recover_ordinary(archive, epoch=1, expected=expected)
            self.assertEqual(len(target.export()), 510)
            self.assertEqual(target.put('probe', b'p').tick, 511)


HEAVY_SAVER = '''\
import hashlib, json, os, resource, sys, threading, time
sys.path.insert(0, __PROJECT__)
resource.setrlimit(resource.RLIMIT_AS, (72 * 1024 * 1024, 72 * 1024 * 1024))
from replica import Replica
root = sys.argv[1]
mode = sys.argv[2]
BODY = 256 * 1024
N = 384

def body_i(i):
    return i.to_bytes(4, 'big') * (BODY // 4)

def dir_bytes(path):
    total = 0
    for base, _dirs, names in os.walk(path):
        for name in names:
            try:
                total += os.path.getsize(os.path.join(base, name))
            except OSError:
                pass
    return total

db_path = os.path.join(root, 'p.db')
archive = os.path.join(root, 'recovery')
r = Replica(db_path, 'primary', members=('primary', 'standby'))
state = {'stop': False, 'archive_peak': 0, 'source_peak': 0}

def source_dir_bytes():
    # Only the source database's own files (main, WAL, shm, lock files).
    total = 0
    for name in os.listdir(root):
        full = os.path.join(root, name)
        if name.startswith('p.db') and os.path.isfile(full):
            try:
                total += os.path.getsize(full)
            except OSError:
                pass
    return total

def meter():
    while not state['stop']:
        state['archive_peak'] = max(state['archive_peak'],
                                    dir_bytes(archive))
        state['source_peak'] = max(state['source_peak'],
                                   source_dir_bytes())
        time.sleep(0.002)

th = threading.Thread(target=meter)
th.start()
counts = []
try:
    def after_body(digest, size):
        counts.append((digest, size))
        if mode == 'pause' and len(counts) == 300:
            with open(os.path.join(root, 'paused.flag'), 'w') as fh:
                fh.write(str(len(counts)))
            deadline = time.time() + 180
            go = os.path.join(root, 'go.flag')
            die = os.path.join(root, 'die.flag')
            while not (os.path.exists(go) or os.path.exists(die)) \\
                    and time.time() < deadline:
                time.sleep(0.02)
            if os.path.exists(die):
                # Hard process exit while bodies are still unconfirmed and
                # before manifest.json exists.
                os._exit(9)
            if not os.path.exists(go):
                raise OSError('never resumed')
    index = r.save_recovery(archive, after_body=after_body)
    with open(os.path.join(root, 'index.json'), 'w') as fh:
        json.dump(index, fh)
    print('saved', len(index['entries']), 'callbacks', len(counts))
finally:
    state['stop'] = True
    th.join()
    with open(os.path.join(root, 'peak.json'), 'w') as fh:
        json.dump({'archive_peak': state['archive_peak'],
                   'source_peak': state['source_peak']}, fh)
'''


class HeavyRecoveryTests(unittest.TestCase):
    N = 384
    BODY = BODY

    def _build_source(self, root):
        records = [Record('k%03d' % i, i + 1, 'primary',
                          (i.to_bytes(4, 'big') * (self.BODY // 4)))
                   for i in range(self.N)]
        seed(root / 'p.db', 'primary', records, clock=self.N)

    def test_96mib_resumable_archive_under_limits(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            self._build_source(tmp)
            source_peak_baseline = dir_bytes(tmp)
            script = tmp / 'heavy_saver.py'
            script.write_text(HEAVY_SAVER.replace('__PROJECT__', repr(PROJECT)))

            proc = subprocess.Popen(
                [sys.executable, '-I', '-B', str(script), tmp, 'pause'],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            try:
                deadline = time.time() + 180
                paused = tmp / 'paused.flag'
                while not paused.exists() and time.time() < deadline:
                    if proc.poll() is not None:
                        self.fail('saver exited early:\n' + proc.stdout.read())
                    time.sleep(0.02)
                self.assertTrue(paused.exists())

                archive = tmp / 'recovery'
                # No completion marker yet: recovery reports incomplete.
                checker = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
                with self.assertRaises(ReplicationRejected) as caught:
                    checker.recover_ordinary(
                        archive, epoch=1, expected={'k000': None})
                self.assertEqual(caught.exception.reason,
                                 'recovery_incomplete')
                self.assertFalse((archive / 'manifest.json').exists())

                # An independent instance rewrites one confirmed body's key
                # (k000 is among the first 300) and one unconfirmed key.
                writer = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
                write_confirmed = writer.put('k000', b'CONFIRMED-CHANGED')
                write_unconfirmed = writer.put('k350', b'UNCONFIRMED-CHANGED')
                self.assertEqual(write_confirmed.tick, self.N + 1)
                self.assertEqual(write_unconfirmed.tick, self.N + 2)
                del writer

                # Let the saver die hard, still mid-archive.
                (tmp / 'die.flag').write_text('die')
                out, _ = proc.communicate(timeout=60)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
            self.assertEqual(proc.returncode, 9, out)
            self.assertFalse((archive / 'manifest.json').exists())

            # Reopen the source: both independent writes are durable.
            reopened = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
            self.assertEqual(reopened.get('k000'), b'CONFIRMED-CHANGED')
            self.assertEqual(reopened.get('k350'), b'UNCONFIRMED-CHANGED')

            inodes_before = {
                name: os.stat(archive / 'bodies' / name).st_ino
                for name in os.listdir(archive / 'bodies')}
            self.assertEqual(len(inodes_before), 300)

            # Resume in a fresh process under the address-space cap.
            resume_script = tmp / 'resume_saver.py'
            resume_script.write_text(
                HEAVY_SAVER.replace('__PROJECT__', repr(PROJECT))
                .replace("mode == 'pause'", "False"))
            proc2 = run_script(resume_script, tmp, 'resume')
            self.assertEqual(proc2.returncode, 0,
                             proc2.stderr + proc2.stdout)
            # 298 surviving bodies reused; the two changed bodies plus the 84
            # never-persisted bodies are newly transferred (300 - 2 + 84 = 86
            # before pruning leaves 85 callbacks after digest dedup).
            self.assertIn('callbacks 85', proc2.stdout)
            resumed = json.loads((tmp / 'index.json').read_text())
            entries = {e[0]: e for e in resumed['entries']}
            # The retry selected the current committed view.
            self.assertEqual(entries['k000'][1:3],
                             [self.N + 1, 'primary'])
            self.assertEqual(entries['k000'][4],
                             digest_of(b'CONFIRMED-CHANGED'))
            self.assertEqual(entries['k350'][1:3],
                             [self.N + 2, 'primary'])
            self.assertEqual(entries['k350'][4],
                             digest_of(b'UNCONFIRMED-CHANGED'))
            self.assertEqual(resumed['tick'], self.N + 2)

            # Every manifest entry's body exists and matches.
            for key, tick, node, size, digest in resumed['entries']:
                path = archive / 'bodies' / digest
                self.assertTrue(path.exists())
                self.assertEqual(path.stat().st_size, size)
                self.assertEqual(digest_of(path.read_bytes()), digest)

            # Bodies whose content survived unchanged were not rewritten.
            inodes_after = {
                name: os.stat(archive / 'bodies' / name).st_ino
                for name in os.listdir(archive / 'bodies')}
            # k350's new content is distinct from its old body, so the old
            # file survives and is reused; only k000's stale body is pruned.
            unchanged = set(inodes_before) & set(inodes_after)
            self.assertEqual(len(unchanged), 299)
            for name in unchanged:
                self.assertEqual(inodes_before[name], inodes_after[name])
            # The two stale bodies were pruned and only view bodies remain.
            self.assertEqual(
                set(inodes_after),
                set(e[4] for e in resumed['entries'] if e[3] is not None))

            # Re-saving the completed archive transfers nothing.
            before = dir_bytes(archive)
            quiet = tmp / 'quiet.py'
            quiet.write_text(
                "import sys; sys.path.insert(0, %r)\n"
                "import resource\n"
                "resource.setrlimit(resource.RLIMIT_AS, "
                "(72 * 1024 * 1024, 72 * 1024 * 1024))\n"
                "from replica import Replica\n"
                "root = %r\n"
                "r = Replica(root + '/p.db', 'primary', "
                "members=('primary', 'standby'))\n"
                "calls = []\n"
                "index = r.save_recovery(root + '/recovery', "
                "after_body=lambda d, s: calls.append(d))\n"
                "assert calls == [] and len(index['entries']) == 384\n"
                "print('quiet ok')\n" % (PROJECT, str(tmp)))
            proc3 = run_script(quiet)
            self.assertEqual(proc3.returncode, 0,
                             proc3.stderr + proc3.stdout)
            self.assertIn('quiet ok', proc3.stdout)
            self.assertEqual(dir_bytes(archive), before)

            # Disk budgets are counted separately per directory: the archive
            # peak stays within its view total plus 12 MiB, and the source
            # database grows by no more than 12 MiB over the pre-save peak.
            peak = json.loads((tmp / 'peak.json').read_text())
            view_total = sum(e[3] for e in resumed['entries'])
            self.assertLessEqual(
                peak['archive_peak'], view_total + 12 * 1024 * 1024)
            self.assertLessEqual(
                peak['source_peak'],
                source_peak_baseline + 12 * 1024 * 1024)


if __name__ == '__main__':
    unittest.main()
