import contextlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from replica import (ConflictingStamp, Record, Replica, ReplicationRejected)

MEMBERS = ('primary', 'standby')
PROJECT = str(Path(__file__).resolve().parent)

BODY = 256 * 1024


def seed(path, node, records, clock=None):
    """Create a managed database with an exact committed record view."""
    Replica(path, node, members=MEMBERS)
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        db.execute('DELETE FROM records')
        db.executemany('INSERT INTO records VALUES (?,?,?,?)',
                       [(r.key, r.tick, r.node, r.value) for r in records])
        if clock is None:
            clock = max([r.tick for r in records] + [0])
        db.execute('UPDATE replica SET tick=? WHERE id=1', (clock,))
    return Replica(path, node, members=MEMBERS)


def calls_factory(source, log):
    """Wrap the public source entry point, recording every fetch request."""
    @contextmanager
    def open_remote():
        with source.open_repair() as (offer, fetch):
            def counted(keys):
                log.append(tuple(keys))
                return fetch(keys)
            yield offer, counted
    return open_remote


class RepairScenarioTests(unittest.TestCase):
    def test_first_acceptance_scenario(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path = tmp / 'p.db', tmp / 's.db'
            primary = seed(p_path, 'primary', [
                Record('bundle', 5, 'primary', b'SRC'),
                Record('route', 6, 'primary', b'R1'),
                Record('gone', 4, 'primary', None),
            ], clock=6)
            standby = seed(s_path, 'standby', [
                Record('bundle', 2, 'standby', b'SRC'),
                Record('gone', 1, 'standby', b'g'),
            ], clock=2)
            self.assertEqual(standby.export(), (
                Record('bundle', 2, 'standby', b'SRC'),
                Record('gone', 1, 'standby', b'g')))

            log, attempts = [], []

            @contextmanager
            def open_remote():
                with primary.open_repair() as (offer, fetch):
                    attempts.append(offer.tick)

                    def counted(keys):
                        log.append(tuple(keys))
                        if len(attempts) == 1:
                            # Before any route body is read, an independent
                            # target instance replaces bundle with a lower
                            # revision, and an independent source instance
                            # rewrites route.
                            other_target = Replica(s_path, 'standby',
                                                   members=MEMBERS)
                            self.assertEqual(other_target.put('bundle', b'OTHER'),
                                             Record('bundle', 3, 'standby', b'OTHER'))
                            self.assertEqual(other_target.get('bundle'), b'OTHER')
                            other_source = Replica(p_path, 'primary',
                                                   members=MEMBERS)
                            self.assertEqual(other_source.put('route', b'R2').tick, 7)
                        return fetch(keys)
                    yield offer, counted
            result = standby.repair_from(open_remote)

            self.assertEqual(result, (7, 3))
            self.assertEqual(log, [('route',), ('bundle', 'route')])
            self.assertEqual(attempts, [6, 7])
            self.assertEqual(standby.export(), (
                Record('bundle', 5, 'primary', b'SRC'),
                Record('gone', 4, 'primary', None),
                Record('route', 7, 'primary', b'R2')))
            self.assertEqual(standby.get('bundle'), b'SRC')
            self.assertIsNone(standby.get('gone'))
            self.assertEqual(standby.get('route'), b'R2')
            # The target clock advanced to the accepted offer tick.
            self.assertEqual(standby.put('probe', b'p').tick, 8)

    def test_concurrent_higher_target_write_is_retained_and_converges(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path = tmp / 'p.db', tmp / 's.db'
            primary = seed(p_path, 'primary', [
                Record('shared', 5, 'primary', b'S'),
                Record('route', 6, 'primary', b'R'),
            ], clock=6)
            standby = seed(s_path, 'standby', [
                Record('shared', 2, 'standby', b'S'),
                Record('pad', 5, 'standby', b'p'),
            ], clock=5)

            log = []

            @contextmanager
            def open_remote():
                with primary.open_repair() as (offer, fetch):
                    def counted(keys):
                        log.append(tuple(keys))
                        wrapped = fetch(keys)

                        def gen():
                            for record in wrapped:
                                if record.key == 'route':
                                    # A higher-version ordinary local write
                                    # lands while the body is in flight.
                                    other = Replica(s_path, 'standby',
                                                    members=MEMBERS)
                                    local = other.put('shared', b'MINE')
                                    self.assertEqual(local.tick, 6)
                                yield record
                        return gen()
                    yield offer, counted
            self.assertEqual(standby.repair_from(open_remote), (6, 1))
            self.assertEqual(log, [('route',)])
            held = standby.export()
            self.assertEqual(standby.get('shared'), b'MINE')
            self.assertEqual(standby.get('route'), b'R')

            frame = standby.export_frame()
            self.assertEqual(primary.merge_frame(frame), 2)  # shared + pad
            self.assertEqual(primary.merge_frame(standby.export_frame()), 0)
            self.assertEqual(standby.merge_frame(primary.export_frame()), 0)
            self.assertEqual(primary.get('shared'), b'MINE')
            self.assertEqual(standby.get('shared'), b'MINE')
            # The retained write is at least as new as the source it beat.
            shared = [r for r in held if r.key == 'shared'][0]
            self.assertEqual((shared.tick, shared.node), (6, 'standby'))

    def test_no_fetch_when_target_needs_no_bodies(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary', [
                Record('live', 4, 'primary', b'v'),
                Record('gone', 3, 'primary', None),
            ], clock=4)
            standby = seed(tmp / 's.db', 'standby', [
                Record('live', 1, 'standby', b'v'),
                Record('gone', 1, 'standby', b'old'),
            ], clock=1)
            log = []
            result = standby.repair_from(calls_factory(primary, log))
            self.assertEqual(result, (4, 2))
            self.assertEqual(log, [])
            self.assertEqual(standby.export(), (
                Record('gone', 3, 'primary', None),
                Record('live', 4, 'primary', b'v')))
            self.assertEqual(standby.put('probe', b'p').tick, 5)

    def test_empty_live_value_is_fetched_and_kept(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary',
                           [Record('empty', 3, 'primary', b'')], clock=3)
            standby = seed(tmp / 's.db', 'standby',
                           [Record('empty', 1, 'standby', b'x')], clock=1)
            log = []
            self.assertEqual(standby.repair_from(calls_factory(primary, log)),
                             (3, 1))
            self.assertEqual(log, [('empty',)])
            self.assertEqual(standby.get('empty'), b'')

    def test_reuse_body_rewritten_mid_flight_still_yields_manifest_body(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path = tmp / 'p.db', tmp / 's.db'
            primary = seed(p_path, 'primary', [
                Record('bundle', 5, 'primary', b'SRC'),
                Record('route', 6, 'primary', b'R'),
            ], clock=6)
            standby = seed(s_path, 'standby', [
                Record('bundle', 2, 'standby', b'SRC'),
            ], clock=2)
            attempts, logs = [], []

            @contextmanager
            def open_remote():
                with primary.open_repair() as (offer, fetch):
                    attempts.append(offer.tick)

                    def wrapped(keys):
                        logs.append(tuple(keys))
                        inner = fetch(keys)
                        first = len(attempts) == 1

                        def gen():
                            for record in inner:
                                if first and record.key == 'route':
                                    # The target's reuse body for bundle is
                                    # replaced with different content, still
                                    # below the source revision.
                                    other = Replica(s_path, 'standby',
                                                    members=MEMBERS)
                                    other.put('bundle', b'OTHER')
                                yield record
                        return gen()
                    yield offer, wrapped
            self.assertEqual(standby.repair_from(open_remote), (6, 2))
            self.assertEqual(attempts, [6, 6])
            # First attempt asked only for route; the restart asks for bundle too.
            self.assertEqual(logs, [('route',), ('bundle', 'route')])
            bundle = [r for r in standby.export() if r.key == 'bundle'][0]
            self.assertEqual((bundle.tick, bundle.node, bundle.value),
                             (5, 'primary', b'SRC'))
            self.assertEqual(standby.get('route'), b'R')

    def test_both_sites_pull_once_and_converge(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path = tmp / 'p.db', tmp / 's.db'
            primary = seed(p_path, 'primary', [
                Record('shared', 5, 'primary', b'P'),
                Record('p-only', 6, 'primary', b'p'),
            ], clock=6)
            standby = seed(s_path, 'standby', [
                Record('shared', 2, 'standby', b'P'),
                Record('s-only', 7, 'standby', b's'),
            ], clock=7)
            self.assertEqual(standby.repair_from(primary.open_repair), (6, 2))
            self.assertEqual(primary.repair_from(standby.open_repair), (7, 1))
            self.assertEqual(primary.export(), standby.export())
            self.assertEqual(primary.get('shared'), b'P')   # primary revision wins
            self.assertEqual(primary.get('s-only'), b's')
            self.assertEqual(primary.get('p-only'), b'p')

    def test_concurrent_writes_pushing_over_the_limit_reject_whole_repair(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path = tmp / 'p.db', tmp / 's.db'
            extras = [Record('e%03d' % i, 2, 'primary', b'e') for i in range(10)]
            primary = seed(p_path, 'primary',
                           [Record('base', 3, 'primary', b'B')] + extras, clock=3)
            standby = seed(s_path, 'standby',
                           [Record('k%03d' % i, 1, 'standby', b'x')
                            for i in range(503)], clock=1)

            @contextmanager
            def open_remote():
                with primary.open_repair() as (offer, fetch):
                    def wrapped(keys):
                        inner = fetch(keys)

                        def gen():
                            for record in inner:
                                # A concurrent local write adds the 504th
                                # surviving key before commit.
                                Replica(s_path, 'standby',
                                        members=MEMBERS).put('late', b'L')
                                yield record
                        return gen()
                    yield offer, wrapped
            before = standby.export()
            with self.assertRaises(ReplicationRejected) as caught:
                standby.repair_from(open_remote)
            self.assertEqual(caught.exception.reason, 'record_limit')
            reopened = Replica(s_path, 'standby', members=MEMBERS)
            # Only the concurrent local write is visible; nothing imported.
            self.assertEqual(len(reopened.export()), len(before) + 1)
            self.assertIsNone(reopened.get('base'))
            self.assertIsNone(reopened.get('e000'))

    def test_completed_first_round_then_new_source_write_is_picked_up(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary', [
                Record('bundle', 5, 'primary', b'SRC'),
                Record('route', 6, 'primary', b'R1'),
                Record('gone', 4, 'primary', None),
            ], clock=6)
            standby = seed(tmp / 's.db', 'standby', [
                Record('bundle', 2, 'standby', b'SRC'),
                Record('gone', 1, 'standby', b'g'),
            ], clock=2)
            log = []
            self.assertEqual(standby.repair_from(calls_factory(primary, log)),
                             (6, 3))
            self.assertEqual(log, [('route',)])
            self.assertEqual(standby.get('bundle'), b'SRC')
            self.assertEqual(standby.get('route'), b'R1')
            self.assertIsNone(standby.get('gone'))
            # A later source write is seen by a subsequent on-demand repair.
            self.assertEqual(primary.put('route', b'R2').tick, 7)
            log.clear()
            self.assertEqual(standby.repair_from(calls_factory(primary, log)),
                             (7, 1))
            self.assertEqual(log, [('route',)])
            self.assertEqual(standby.get('route'), b'R2')

    def test_same_stamp_same_content_changes_nothing_but_advances_clock(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary', [
                Record('a', 4, 'primary', b'same'),
                Record('b', 3, 'primary', b'b'),
            ], clock=4)
            standby = seed(tmp / 's.db', 'standby', [
                Record('a', 4, 'primary', b'same'),
                Record('b', 3, 'primary', b'b'),
            ], clock=1)
            log = []
            self.assertEqual(standby.repair_from(calls_factory(primary, log)),
                             (4, 0))
            self.assertEqual(log, [])
            self.assertEqual(standby.export(), primary.export())
            self.assertEqual(standby.put('probe', b'p').tick, 5)

    def test_target_local_writes_complete_while_source_iterates(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary',
                           [Record('a', 2, 'primary', b'A')], clock=2)
            standby = seed(tmp / 's.db', 'standby', [], clock=0)
            log = []
            with primary.open_repair() as (offer, fetch):
                # An independent instance writes the source while the manifest
                # iteration is open; the manifest snapshot stays fixed.
                other_source = Replica(tmp / 'p.db', 'primary', members=MEMBERS)
                self.assertEqual(other_source.put('a', b'NEW').tick, 3)

                def counted(keys):
                    log.append(tuple(keys))
                    return fetch(keys)
                standby.repair_from(lambda: _SingleShot(offer, counted))
            self.assertEqual(log, [('a',)])
            self.assertEqual(standby.get('a'), b'A')  # the offered snapshot
            self.assertEqual(standby.put('probe', b'p').tick, 3)
            log.clear()
            self.assertEqual(standby.repair_from(calls_factory(primary, log)),
                             (3, 1))
            self.assertEqual(standby.get('a'), b'NEW')


class _SingleShot:
    """Yield one already-open ``(offer, fetch)`` pair as a context manager."""

    def __init__(self, offer, fetch):
        self._pair = (offer, fetch)

    def __enter__(self):
        return self._pair

    def __exit__(self, *exc):
        return False



class RepairFailureTests(unittest.TestCase):
    def _base(self, tmp):
        p_path, s_path = tmp / 'p.db', tmp / 's.db'
        primary = seed(p_path, 'primary', [
            Record('alpha', 3, 'primary', b'A' * 1000),
            Record('beta', 4, 'primary', b'B' * 1000),
        ], clock=4)
        standby = seed(s_path, 'standby', [Record('localbase', 1, 'standby', b'l')],
                       clock=1)
        return p_path, s_path, primary, standby

    def _broken_factory(self, primary, s_path, mode):
        @contextmanager
        def open_remote():
            with primary.open_repair() as (offer, fetch):
                if mode == 'wrong-bytes':
                    def bad(keys):
                        def gen():
                            yield Record('alpha', 3, 'primary', b'A' * 1000)
                            yield Record('beta', 4, 'primary', b'WRONG')
                        return gen()
                elif mode == 'oserror':
                    def bad(keys):
                        def gen():
                            yield Record('alpha', 3, 'primary', b'A' * 1000)
                            other = Replica(s_path, 'standby', members=MEMBERS)
                            other.put('local', b'L'
                                      )  # committed during the sync
                            raise OSError('transport reset')
                        return gen()
                else:
                    bad = fetch
                yield offer, bad
        return open_remote

    def test_invalid_bytes_reject_without_importing_anything(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path, primary, standby = self._base(tmp)
            before = standby.export()
            with self.assertRaises(ReplicationRejected) as caught:
                standby.repair_from(self._broken_factory(primary, s_path,
                                                         'wrong-bytes'))
            self.assertEqual(caught.exception.reason, 'invalid_repair')
            reopened = Replica(s_path, 'standby', members=MEMBERS)
            self.assertEqual(reopened.export(), before)
            self.assertEqual(reopened.put('probe', b'p').tick, 2)
            # A full retry succeeds.
            self.assertEqual(reopened.repair_from(primary.open_repair), (4, 2))
            self.assertEqual(reopened.get('alpha'), b'A' * 1000)
            self.assertEqual(reopened.get('beta'), b'B' * 1000)

    def test_oserror_propagates_and_keeps_local_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path, primary, standby = self._base(tmp)
            before = standby.export()
            with self.assertRaises(OSError):
                standby.repair_from(self._broken_factory(primary, s_path,
                                                         'oserror'))
            # Neither alpha nor the manifest clock was imported.
            reopened = Replica(s_path, 'standby', members=MEMBERS)
            self.assertEqual(set(r.key for r in reopened.export()),
                             {'localbase', 'local'})
            self.assertIsNone(reopened.get('alpha'))
            probe = reopened.put('probe', b'p')
            self.assertEqual(probe.tick, 3)  # local clock only: 1,2
            # Full retry imports both keys and keeps every local write.
            self.assertEqual(reopened.repair_from(primary.open_repair), (4, 2))
            self.assertEqual(reopened.get('local'), b'L')
            self.assertEqual(reopened.get('probe'), b'p')
            self.assertEqual(reopened.put('after', b'a').tick, 5)

    def test_process_exit_mid_transport_leaves_target_intact(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path, primary, standby = self._base(tmp)
            before = standby.export()
            script = tmp / 'receiver.py'
            script.write_text(RECEIVER.replace('__PROJECT__', repr(PROJECT)))
            proc = subprocess.run(
                [sys.executable, '-I', '-B', str(script), str(p_path), str(s_path),
                 'exit'], capture_output=True, text=True)
            self.assertEqual(proc.returncode, 9, proc.stderr)
            reopened = Replica(s_path, 'standby', members=MEMBERS)
            self.assertEqual(reopened.export(), before)
            self.assertEqual(reopened.put('probe', b'p').tick, 2)
            reopen2 = Replica(s_path, 'standby', members=MEMBERS)
            self.assertEqual(reopen2.repair_from(primary.open_repair), (4, 2))

    def test_same_stamp_different_content_conflicts_before_fetch(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary',
                           [Record('dup', 3, 'primary', b'one')], clock=3)
            standby = seed(tmp / 's.db', 'standby',
                           [Record('dup', 3, 'primary', b'two')], clock=3)
            log = []
            with self.assertRaises(ConflictingStamp):
                standby.repair_from(calls_factory(primary, log))
            self.assertEqual(log, [])
            self.assertEqual(standby.get('dup'), b'two')

    def test_wrong_epoch_rejects_before_fetch(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary',
                           [Record('a', 2, 'primary', b'a')], clock=2)
            primary.put('dead', b'd')
            primary.delete('dead')
            self.assertEqual(primary.compact(), (2, 1))
            standby = seed(tmp / 's.db', 'standby',
                           [Record('b', 1, 'standby', b'b')], clock=1)
            log = []
            with self.assertRaises(ReplicationRejected) as caught:
                standby.repair_from(calls_factory(primary, log))
            self.assertEqual(caught.exception.reason, 'wrong_epoch')
            self.assertEqual(log, [])
            self.assertEqual(standby.export(), (Record('b', 1, 'standby', b'b'),))

    def test_unmanaged_replica_rejects_repair(self):
        with tempfile.TemporaryDirectory() as tmp:
            plain = Replica(Path(tmp) / 'plain.db', 'solo')

            @contextmanager
            def remote():
                yield object(), lambda keys: iter(())
            with self.assertRaises(ValueError):
                plain.repair_from(remote)
            with self.assertRaises(ValueError):
                with plain.open_repair():
                    pass

    def test_source_stale_body_restarts_then_succeeds(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path = tmp / 'p.db', tmp / 's.db'
            primary = seed(p_path, 'primary', [
                Record('a', 3, 'primary', b'AAA'),
                Record('b', 4, 'primary', b'BBB'),
            ], clock=4)
            standby = seed(s_path, 'standby', [], clock=0)
            attempts, logs = [], []

            @contextmanager
            def open_remote():
                with primary.open_repair() as (offer, fetch):
                    attempts.append(offer.tick)

                    def wrapped(keys):
                        logs.append(tuple(keys))
                        inner = fetch(keys)
                        first = len(attempts) == 1

                        def gen():
                            for record in inner:
                                if first and record.key == 'a':
                                    # Simulate the source losing the listed
                                    # revision mid-transfer.
                                    raise ReplicationRejected('repair_stale')
                                yield record
                        return gen()
                    yield offer, wrapped
            self.assertEqual(standby.repair_from(open_remote), (4, 2))
            self.assertEqual(attempts, [4, 4])
            self.assertEqual(logs, [('a', 'b'), ('a', 'b')])
            self.assertEqual(standby.export(), (
                Record('a', 3, 'primary', b'AAA'),
                Record('b', 4, 'primary', b'BBB')))

    def test_stale_on_both_attempts_is_final(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary',
                           [Record('a', 3, 'primary', b'AAA')], clock=3)
            standby = seed(tmp / 's.db', 'standby', [], clock=0)

            @contextmanager
            def open_remote():
                with primary.open_repair() as (offer, fetch):
                    def broken(keys):
                        def gen():
                            raise ReplicationRejected('repair_stale')
                            yield  # pragma: no cover
                        return gen()
                    yield offer, broken
            before = standby.export()
            with self.assertRaises(ReplicationRejected) as caught:
                standby.repair_from(open_remote)
            self.assertEqual(caught.exception.reason, 'repair_stale')
            self.assertEqual(standby.export(), before)

    def test_fetch_rejects_invalid_requests(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary', [
                Record('dead', 2, 'primary', None),
                Record('live', 3, 'primary', b'v'),
            ], clock=3)
            with primary.open_repair() as (offer, fetch):
                with self.assertRaises(ValueError):
                    fetch(())
                with self.assertRaises(ValueError):
                    fetch(('live', 'live'))
                with self.assertRaises(ValueError):
                    fetch(('missing',))
                with self.assertRaises(ValueError):
                    fetch(('live', 'dead'))
                with self.assertRaises(ValueError):
                    fetch(('live', 'a'))  # not ascending
                records = list(fetch(('live',)))
                self.assertEqual(records,
                                 [Record('live', 3, 'primary', b'v')])

    def test_only_one_repair_in_progress_per_database(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            primary = seed(tmp / 'p.db', 'primary',
                           [Record('a', 2, 'primary', b'AA')], clock=2)
            standby = seed(tmp / 's.db', 'standby', [], clock=0)
            with primary.open_repair() as (offer, fetch):
                with self.assertRaises(ValueError):
                    primary.open_repair().__enter__()
                # The target is also busy while its own repair runs.
                with self.assertRaises(ValueError):
                    standby.repair_from(lambda: primary.open_repair())
            self.assertEqual(standby.repair_from(primary.open_repair), (2, 1))



RECEIVER = '''\
import os, sys
from contextlib import contextmanager
sys.path.insert(0, __PROJECT__)
from replica import Replica
src, dst, mode = sys.argv[1], sys.argv[2], sys.argv[3]
p = Replica(src, 'primary', members=('primary', 'standby'))
s = Replica(dst, 'standby', members=('primary', 'standby'))

@contextmanager
def open_remote():
    with p.open_repair() as (offer, fetch):
        def once(keys):
            def gen():
                record = next(fetch(keys))
                yield record
                if mode == 'exit':
                    os._exit(9)
                yield from fetch(keys)
            return gen()
        yield offer, once

print(s.repair_from(open_remote))
'''


HEAVY_REPAIR = '''\
import contextlib, json, os, resource, sys
from contextlib import contextmanager
sys.path.insert(0, __PROJECT__)
resource.setrlimit(resource.RLIMIT_AS, (72 * 1024 * 1024, 72 * 1024 * 1024))
from replica import Record, Replica
root, mode = sys.argv[1], sys.argv[2]
p_path = os.path.join(root, 'p.db')
s_path = os.path.join(root, 's.db')
p = Replica(p_path, 'primary', members=('primary', 'standby'))
s = Replica(s_path, 'standby', members=('primary', 'standby'))

def stream_descriptors(path):
    """Walk the record set by key without materialising every body at once."""
    import sqlite3
    with contextlib.closing(sqlite3.connect(path)) as db:
        db.execute('PRAGMA cache_size=-2048')
        for key, tick, node, value in db.execute(
                'SELECT key,tick,node,value FROM records ORDER BY key'):
            yield key, tick, node, None if value is None else len(value)

log = []
sent = [0]

@contextmanager
def source_entry():
    with p.open_repair() as (offer, fetch):
        def counted(keys):
            log.append(list(keys))
            inner = fetch(keys)
            def gen():
                for record in inner:
                    if record.value is not None:
                        sent[0] += len(record.value)
                    yield record
            return gen()
        yield offer, counted

report = {}
if mode == 'forward':
    result = s.repair_from(source_entry)
    report['result'] = list(result)
elif mode == 'reverse':
    result = p.repair_from(lambda: s.open_repair())
    report['result'] = list(result)
report['log'] = log
report['sent'] = sent[0]
# Describe each record's stamp and body size without loading all bodies at once.
report['s_export'] = [[key, tick, node, size]
                     for key, tick, node, size in stream_descriptors(s_path)]
report['p_export'] = [[key, tick, node, size]
                     for key, tick, node, size in stream_descriptors(p_path)]
print(json.dumps(report))
'''


class HeavyRepairTests(unittest.TestCase):
    N_LIVE = 384     # 384 * 256 KiB == 96 MiB of live bodies
    N_MISSING = 24   # a sixth of a MiB each, the only bodies to transfer
    N_TOMB = 8

    def _build(self, root):
        p_path, s_path = root / 'p.db', root / 's.db'
        body = lambda i: (i.to_bytes(4, 'big') * (BODY // 4))
        source_records = []
        target_records = []
        missing = []
        for i in range(self.N_LIVE):
            key = 'k%03d' % i
            value = body(i)
            source_records.append(Record(key, i + 2, 'primary', value))
            if i < self.N_LIVE - self.N_MISSING:
                target_records.append(Record(key, 1, 'standby', value))
            else:
                missing.append(key)
        for i in range(self.N_TOMB):
            source_records.append(Record('dead%02d' % i, self.N_LIVE + 2 + i,
                                         'primary', None))
        source_records.sort(key=lambda r: r.key)
        target_records.sort(key=lambda r: r.key)
        seed(p_path, 'primary', source_records,
             clock=max(r.tick for r in source_records))
        seed(s_path, 'standby', target_records, clock=1)
        return missing

    def _run(self, root, mode):
        script = Path(root) / 'heavy_repair.py'
        script.write_text(HEAVY_REPAIR.replace('__PROJECT__', repr(PROJECT)))
        proc = subprocess.run(
            [sys.executable, '-I', '-B', str(script), str(root), mode],
            capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
        return json.loads(proc.stdout)

    def test_96mib_source_repair_under_72mib_address_space(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing = self._build(root)
            report = self._run(root, 'forward')
            # Only the missing live bodies were requested and transferred.
            self.assertEqual(report['log'], [sorted(missing)])
            self.assertEqual(report['sent'], len(missing) * BODY)
            # Highest source stamp is the last tombstone; every source live key
            # wins and every tombstone is added.
            self.assertEqual(report['result'],
                             [self.N_LIVE + 2 + self.N_TOMB - 1,
                              self.N_LIVE + self.N_TOMB])
            # Same-body keys adopted the source revision without a body request.
            exports = {row[0]: (row[1], row[2], row[3])
                       for row in report['s_export']}
            for i in range(self.N_LIVE - self.N_MISSING):
                self.assertEqual(exports['k%03d' % i],
                                 (i + 2, 'primary', BODY))
            for key in missing:
                self.assertEqual(exports[key][1:], ('primary', BODY))
            for i in range(self.N_TOMB):
                self.assertEqual(exports['dead%02d' % i][2], None)

            # Reverse repair transfers nothing and both manifests agree.
            reverse = self._run(root, 'reverse')
            self.assertEqual(reverse['log'], [])
            self.assertEqual(reverse['sent'], 0)
            self.assertEqual(reverse['result'][1], 0)
            self.assertEqual(reverse['p_export'], reverse['s_export'])

            # Ordinary frames observe the same values, tombstones, revisions.
            p = Replica(root / 'p.db', 'primary', members=MEMBERS)
            s = Replica(root / 's.db', 'standby', members=MEMBERS)
            self.assertEqual(s.merge_frame(p.export_frame()), 0)
            self.assertEqual(p.merge_frame(s.export_frame()), 0)
            self.assertEqual(p.export(), s.export())


if __name__ == '__main__':
    unittest.main()
