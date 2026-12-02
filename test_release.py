import contextlib
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from replica import (ConflictingStamp, Release, Replica, ReplicationRejected)

MEMBERS = ('primary', 'standby')
PROJECT = str(Path(__file__).resolve().parent)


def open_db(tmp, node):
    return Replica(Path(tmp) / ('%s.db' % node), node, members=MEMBERS)


class ReleaseAcceptanceTests(unittest.TestCase):
    def _pair(self, tmp):
        primary, standby = open_db(tmp, 'primary'), open_db(tmp, 'standby')
        # Both sites receive the same initial configuration.
        initial = primary.publish_release(
            (), (('quota', b'q0'), ('renderer', b'r0'), ('route', b'rt0')))
        self.assertEqual(initial.revision, (1, 'primary'))
        self.assertEqual(standby.merge_releases('primary', primary.iter_releases()), 1)
        return primary, standby, initial

    def test_offline_branches_rejudge_consistently_after_reconnect(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary, standby, initial = self._pair(tmp)
            rev0 = initial.revision

            # Primary branch: new renderer based on the original revision plus a
            # quota deletion, in one multi-key release.
            p_first = primary.publish_release(
                (('renderer', rev0),),
                (('quota', None), ('renderer', b'rA')))
            self.assertEqual(p_first.revision, (2, 'primary'))

            # Standby branch: different renderer and quota based on the same
            # original revision (same tick; primary node name sorts first).
            s_first = standby.publish_release(
                (('renderer', rev0),),
                (('quota', b'qB'), ('renderer', b'rB')))
            self.assertEqual(s_first.revision, (2, 'standby'))
            # Then a route that depends on the standby's own renderer.
            s_route = standby.publish_release(
                (('renderer', s_first.revision),), (('route', b'rtB'),))
            self.assertEqual(s_route.revision, (3, 'standby'))
            # A standby release unrelated to the conflict stays applied.
            s_keep = standby.publish_release((), (('kept', b'k'),))

            # Primary's later release depends on the quota-deleting revision.
            p_notice = primary.publish_release(
                (('quota', p_first.revision),), (('notice', b'n1'),))
            self.assertEqual(p_notice.revision, (3, 'primary'))

            # Deliver the notice first: it must be blocked without the premise.
            self.assertEqual(standby.merge_releases('primary', iter([p_notice])), 1)
            self.assertEqual(standby.release_status(p_notice.revision), 'blocked')
            self.assertEqual(standby.read_release(('notice',)),
                             {'notice': (None, None)})

            # Then the late primary first release arrives.
            self.assertEqual(standby.merge_releases('primary', iter([p_first])), 1)

            expected_reads = {
                'renderer': (p_first.revision, b'rA'),
                'quota': (p_first.revision, None),       # deletion revision kept
                'route': (rev0, b'rt0'),                 # initial route restored
                'notice': (p_notice.revision, b'n1'),    # now applied
                'kept': (s_keep.revision, b'k'),         # unrelated standby release
            }
            self.assertEqual(
                standby.read_release(('renderer', 'quota', 'route', 'notice', 'kept')),
                expected_reads)
            self.assertEqual(standby.release_status(p_first.revision), 'applied')
            self.assertEqual(standby.release_status(s_first.revision), 'blocked')
            self.assertEqual(standby.release_status(s_route.revision), 'blocked')
            self.assertEqual(standby.release_status(p_notice.revision), 'applied')

            # Blocked candidates remain exportable from their origin site.
            origins = {rel.revision: rel for rel in standby.iter_releases()}
            self.assertEqual(origins[s_first.revision].writes, s_first.writes)
            self.assertEqual(origins[s_route.revision].writes, s_route.writes)

            # After the primary receives the standby's exports, both sites show
            # identical revisions, values and statuses.
            self.assertEqual(primary.merge_releases('standby', standby.iter_releases()), 3)
            keys = ('renderer', 'quota', 'route', 'notice', 'kept')
            self.assertEqual(primary.read_release(keys), standby.read_release(keys))
            for revision in (p_first.revision, p_notice.revision,
                             s_first.revision, s_route.revision, s_keep.revision):
                self.assertEqual(primary.release_status(revision),
                                 standby.release_status(revision))

            # Republishing with an obsolete revision is rejected and consumes no
            # revision number.
            with self.assertRaises(ReplicationRejected) as caught:
                standby.publish_release((('renderer', rev0),),
                                      (('renderer', b'late'),))
            self.assertEqual(caught.exception.reason, 'unsatisfied_release')
            follow = standby.publish_release((), (('extra', b'e'),))
            self.assertEqual(follow.tick, 5)  # max committed clock was 4 (s_keep)

    def test_publish_limit_violations_are_plain_value_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = open_db(tmp, 'primary')
            # Per-node candidate budget exhausted by local publishes.
            for i in range(128):
                db.publish_release((), (('k%03d' % i, b'v'),))
            with self.assertRaises(ValueError):
                db.publish_release((), (('extra', b'v'),))

        with tempfile.TemporaryDirectory() as tmp:
            # Distinct-key limit across the whole release key space.
            db = open_db(tmp, 'primary')
            # 32 releases * 16 keys = 512 distinct keys exactly.
            for i in range(32):
                db.publish_release(
                    (), tuple(('d%03d' % (i * 16 + j), b'x') for j in range(16)))
            with self.assertRaises(ValueError):
                db.publish_release((), (('one-more', b'x'),))

    def test_unconditional_release_and_never_written_semantics(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = open_db(tmp, 'standby')
            rel = db.publish_release((), (('a', b'1'), ('b', None)))
            self.assertEqual(rel.revision, (1, 'standby'))
            self.assertEqual(db.read_release(('a', 'b', 'c')), {
                'a': ((1, 'standby'), b'1'),
                'b': ((1, 'standby'), None),   # deletion revision distinct from...
                'c': (None, None)})            # ...a key never written

    def test_publish_rejected_without_candidate_or_clock_consumption(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = open_db(tmp, 'primary')
            db.publish_release((), (('a', b'1'),))
            before = tuple(db.iter_releases())
            with self.assertRaises(ReplicationRejected) as caught:
                db.publish_release((('a', None),), (('a', b'2'),))
            self.assertEqual(caught.exception.reason, 'unsatisfied_release')
            self.assertEqual(tuple(db.iter_releases()), before)
            self.assertEqual(db.publish_release((), (('z', b'z'),)).tick, 2)

    def test_merge_dedupes_conflicts_and_reorders(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary, standby, _ = self._pair(tmp)
            r2 = primary.publish_release((), (('x', b'2'),))
            r3 = primary.publish_release((), (('y', b'3'),))
            # Out of order, with an exact duplicate inside the same batch.
            added = standby.merge_releases(
                'primary', iter([r3, r2, r3]))
            self.assertEqual(added, 2)
            self.assertEqual(standby.merge_releases('primary', iter([r2, r3])), 0)
            evil = Release(r2.tick, 'primary', (), (('x', b'EVIL'),))
            with self.assertRaises(ConflictingStamp):
                standby.merge_releases('primary', iter([evil, r3]))
            # Nothing from the conflicting batch landed; earlier result intact.
            self.assertEqual(standby.read_release(('x', 'y')), {
                'x': (r2.revision, b'2'), 'y': (r3.revision, b'3')})

    def test_merge_rejects_bad_sources_and_shapes(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary, standby, _ = self._pair(tmp)
            for bad_source in ('standby', 'nobody', 7):
                with self.assertRaises(ReplicationRejected) as caught:
                    standby.merge_releases(bad_source, iter(()))
                self.assertEqual(caught.exception.reason, 'wrong_peer')
            # Embedded node does not match the claimed source.
            forged = Release(9, 'primary', (), (('z', b'z'),))
            with self.assertRaises(ReplicationRejected) as caught:
                primary.merge_releases('standby', iter([forged]))
            self.assertEqual(caught.exception.reason, 'wrong_peer')
            cases = [
                Release(True, 'primary', (), (('z', b'z'),)),          # bool tick
                Release(2 ** 63, 'primary', (), (('z', b'z'),)),      # tick limit
                Release(2, 'primary', (), tuple(
                    ('k%02d' % i, b'v') for i in range(17))),          # >16 writes
                Release(2, 'primary', (), ()),                         # no writes
                Release(2, 'primary', (), (('z', 'not-bytes'),)),      # bad value
                Release(2, 'primary', (), (('z', True),)),             # bool value
                Release(2, 'primary', (), (('z', b'v'),
                                           ('z', b'w'),)),             # dup keys
            ]
            for bad in cases:
                with self.assertRaises(ReplicationRejected) as caught:
                    standby.merge_releases('primary', iter([bad]))
                self.assertEqual(caught.exception.reason, 'invalid_release', bad)
            # Batch item cap, including resends.
            too_many = [Release(100 + i, 'primary', (), (('h%03d' % i, b'h'),))
                        for i in range(129)]
            with self.assertRaises(ReplicationRejected) as caught:
                standby.merge_releases('primary', iter(too_many))
            self.assertEqual(caught.exception.reason, 'invalid_release')

    def test_limits_per_node_and_distinct_keys(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary, standby, _ = self._pair(tmp)
            flood = [Release(100 + i, 'primary', (), (('f%03d' % i, b'f'),))
                     for i in range(127)]  # plus the initial = 128 for primary
            self.assertEqual(standby.merge_releases('primary', iter(flood)), 127)
            with self.assertRaises(ReplicationRejected) as caught:
                standby.merge_releases(
                    'primary', iter([Release(900, 'primary', (),
                                             (('f999', b'f'),))]))
            self.assertEqual(caught.exception.reason, 'invalid_release')
            # The standby still has its own 128-candidate budget.
            self.assertEqual(standby.publish_release((), (('own', b'o'),)).node,
                             'standby')

        with tempfile.TemporaryDirectory() as tmp:
            primary, standby, _ = self._pair(tmp)
            many = [Release(1000 + i, 'primary', (),
                            (('d%03d' % (i * 2), b'x'),
                             ('d%03d' % (i * 2 + 1), b'x')))
                    for i in range(256)]  # 512 new keys + 'quota' etc. > 512
            with self.assertRaises(ReplicationRejected) as caught:
                standby.merge_releases('primary', iter(many))
            self.assertEqual(caught.exception.reason, 'invalid_release')
            with contextlib.closing(sqlite3.connect(Path(tmp) / 'standby.db')) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM release_staging').fetchone()[0], 0)

    def test_concurrent_local_publish_during_consumption_is_judged_at_commit(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary, standby, _ = self._pair(tmp)
            remote = [Release(100 + i, 'primary', (),
                              (('r%02d' % i, b'v'),)) for i in range(6)]

            def slow():
                for i, rel in enumerate(remote):
                    if i == 3:
                        other = open_db(tmp, 'standby')
                        local = other.publish_release((), (('local', b'L'),))
                        # Staged remote candidates are invisible to the other
                        # instance; its own commit is visible.
                        self.assertIsNone(other.release_status(remote[0].revision))
                        self.assertEqual(
                            other.read_release(('r00', 'local')),
                            {'r00': (None, None),
                             'local': (local.revision, b'L')})
                    yield rel

            self.assertEqual(standby.merge_releases('primary', slow()), 6)
            self.assertEqual(standby.read_release(('local',))['local'][1], b'L')

    def test_oserror_aborts_and_same_input_retries(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary, standby, _ = self._pair(tmp)
            batch = [Release(100 + i, 'primary', (),
                             (('b%02d' % i, b'v'),)) for i in range(8)]

            def broken():
                for i, rel in enumerate(batch):
                    if i == 4:
                        raise OSError('transport reset')
                    yield rel

            with self.assertRaises(OSError):
                standby.merge_releases('primary', broken())
            for rel in batch:
                self.assertIsNone(standby.release_status(rel.revision))
            probe = standby.publish_release((), (('probe', b'p'),))
            self.assertEqual(probe.tick, 2)
            # Reopen and retry; both the local publish and the batch survive.
            reopened = open_db(tmp, 'standby')
            self.assertEqual(reopened.merge_releases('primary', iter(batch)), 8)
            self.assertEqual(reopened.read_release(('probe',))['probe'][1], b'p')
            self.assertEqual(reopened.read_release(('b07',))['b07'][1], b'v')
            self.assertEqual(reopened.merge_releases('primary', iter(batch)), 0)

    def test_unmanaged_replicas_reject_release_api(self):
        with tempfile.TemporaryDirectory() as tmp:
            plain = Replica(Path(tmp) / 'plain.db', 'solo')
            for call in (lambda: plain.publish_release((), (('k', b'v'),)),
                         lambda: plain.iter_releases(),
                         lambda: plain.read_release(('k',)),
                         lambda: plain.release_status((1, 'x')),
                         lambda: plain.merge_releases('x', iter(()))):
                with self.assertRaises(ValueError):
                    call()

    def test_read_release_rules(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = open_db(tmp, 'primary')
            with self.assertRaises(ValueError):
                db.read_release(('a', 'a'))
            with self.assertRaises(ValueError):
                db.read_release(tuple('k%02d' % i for i in range(17)))
            self.assertEqual(db.read_release(()), {})
            self.assertEqual(db.read_release(('missing',)),
                             {'missing': (None, None)})


def _run(script, *args):
    return subprocess.run([sys.executable, '-I', '-B', script, *map(str, args)],
                          capture_output=True, text=True)


HEAVY_RELEASE = '''\
import os, pickle, resource, sys, time
sys.path.insert(0, __PROJECT__)
from replica import Release, Replica, ConflictingStamp
resource.setrlimit(resource.RLIMIT_AS, (72 * 1024 * 1024, 72 * 1024 * 1024))
target, source, mode = sys.argv[1], sys.argv[2], sys.argv[3]
N_REL, W, V = 24, 16, 256 * 1024
assert N_REL * W * V == 96 * 1024 * 1024

def make_release(i):
    writes = tuple(('blob%03d' % (i * W + j),
                    ((i * W + j).to_bytes(4, 'big') * (V // 4))) for j in range(W))
    return Release(100 + i, 'primary', (), writes)

def wait(flag):
    deadline = time.time() + 60
    while not os.path.exists(flag) and time.time() < deadline:
        time.sleep(0.02)

def standby():
    return Replica(os.path.join(target, 's.db'), 'standby',
                   members=('primary', 'standby'))

def stream(fail_at=None):
    with open(os.path.join(source, 'batch.pkl'), 'rb') as fh:
        i = 0
        while True:
            try:
                rel = pickle.load(fh)
            except EOFError:
                return
            if fail_at is not None and i == fail_at:
                open(os.path.join(target, 'ready.flag'), 'w').close()
                wait(os.path.join(target, 'go.flag'))
                if mode == 'stream-fail':
                    raise OSError('transport reset')
            yield rel
            i += 1

if mode == 'source':
    p = Replica(os.path.join(source, 'p.db'), 'primary',
                members=('primary', 'standby'))
    p.publish_release((), (('seed', b'seed-value'),))
    with open(os.path.join(source, 'batch.pkl'), 'wb') as fh:
        for i in range(N_REL):
            pickle.dump(make_release(i), fh)
    print('source')
elif mode == 'seed':
    p = Replica(os.path.join(source, 'p.db'), 'primary',
                members=('primary', 'standby'))
    print(standby().merge_releases('primary', p.iter_releases()))
elif mode in ('stream-ok', 'stream-fail'):
    index = int(sys.argv[4])
    try:
        print(standby().merge_releases('primary', stream(index)))
    except OSError as exc:
        if mode != 'stream-fail':
            raise
        print('interrupted', exc)
elif mode == 'publish':
    wait(os.path.join(target, 'ready.flag'))
    key = sys.argv[4]
    s = standby()
    rel = s.publish_release((), ((key, ('%s-small' % key).encode()),))
    assert s.release_status((100, 'primary')) is None
    assert s.read_release(('blob000',)) == {'blob000': (None, None)}
    open(os.path.join(target, 'go.flag'), 'w').close()
    print(rel.revision)
elif mode == 'verify':
    s = standby()
    batch_path = os.path.join(source, 'batch.pkl')

    def load_all():
        with open(batch_path, 'rb') as fh:
            while True:
                try:
                    yield pickle.load(fh)
                except EOFError:
                    return

    count = 0
    first = None
    for rel in load_all():
        if first is None:
            first = rel
        assert s.release_status(rel.revision) == 'applied'
        got = s.read_release(tuple(k for k, _ in rel.writes))
        for key, value in rel.writes:
            assert got[key] == (rel.revision, value)
        count += 1
    assert count == N_REL
    assert s.read_release(('seed',))['seed'][1] == b'seed-value'
    assert s.read_release(('local',))['local'][1] == b'local-small'
    assert s.read_release(('local2',))['local2'][1] == b'local2-small'
    # Exact resend, streamed one item at a time, is a no-op.
    assert s.merge_releases('primary', load_all()) == 0
    # A late same-revision conflict changes nothing already committed and
    # does not admit the earlier new candidate in its own batch.
    new_rel = Release(500, 'primary', (), (('extra', b'e'),))
    evil = Release(first.tick, 'primary', (), (('tampered', b'x'),))
    try:
        s.merge_releases('primary', iter([new_rel, evil]))
    except ConflictingStamp:
        pass
    else:
        raise AssertionError('conflict expected')
    assert s.release_status((500, 'primary')) is None
    assert s.read_release(('extra',)) == {'extra': (None, None)}
    print('verified', count)
'''


class HeavyReleaseTests(unittest.TestCase):
    def _script(self, tmp):
        path = Path(tmp) / 'heavy_release.py'
        path.write_text(HEAVY_RELEASE.replace('__PROJECT__', repr(PROJECT)))
        return str(path)

    @staticmethod
    def _target_bytes(target):
        total = 0
        for name in os.listdir(target):
            if name == 's.db' or name.startswith('s.db-') or name == 's.db.releases':
                try:
                    total += os.path.getsize(Path(target) / name)
                except FileNotFoundError:
                    pass
        return total

    def test_96mib_batch_under_72mib_address_space_and_storage_budget(self):
        values_sum = 96 * 1024 * 1024
        budget = values_sum + 16 * 1024 * 1024
        with tempfile.TemporaryDirectory() as root:
            target = Path(root) / 'target'
            source = Path(root) / 'source'
            target.mkdir(), source.mkdir()
            script = self._script(root)

            def run(mode, *args):
                proc = _run(script, str(target), str(source), mode, *map(str, args))
                self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
                return proc.stdout.strip()

            self.assertEqual(run('source'), 'source')
            self.assertEqual(run('seed'), '1')

            def phase(mode, key, index=5):
                for flag in ('ready.flag', 'go.flag'):
                    f = target / flag
                    if f.exists():
                        f.unlink()

                class Meter(threading.Thread):
                    def __init__(self, target_dir):
                        super().__init__()
                        self.target_dir = target_dir
                        self.peak = 0
                        self.stop = False

                    def run(self):
                        while not self.stop:
                            self.peak = max(
                                self.peak,
                                HeavyReleaseTests._target_bytes(self.target_dir))
                            time.sleep(0.005)

                meter = Meter(target)
                base = self._target_bytes(target)
                meter.start()
                consumer = subprocess.Popen(
                    [sys.executable, '-I', '-B', script, str(target), str(source),
                     mode, str(index)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                deadline = time.time() + 60
                while not (target / 'ready.flag').exists():
                    self.assertIsNone(consumer.poll())
                    self.assertLess(time.time(), deadline)
                    time.sleep(0.02)
                run('publish', key)  # independent process publishes and unblocks
                out, err = consumer.communicate(timeout=120)
                meter.stop = True
                meter.join()
                self.assertEqual(consumer.returncode, 0, err.decode() + out.decode())
                peak = meter.peak - base
                self.assertLessEqual(peak, budget, peak)
                return peak

            # First the OSError-interrupted run: no remote candidate survives.
            peak1 = phase('stream-fail', 'local')
            probe = Replica(target / 's.db', 'standby',
                            members=MEMBERS)
            self.assertIsNone(probe.release_status((100, 'primary')))
            self.assertEqual(probe.read_release(('blob000', 'local', 'seed')), {
                'blob000': (None, None),
                'local': ((2, 'standby'), b'local-small'),
                'seed': ((1, 'primary'), b'seed-value')})

            # Then the full successful run under the same address-space cap.
            peak2 = phase('stream-ok', 'local2')
            self.assertEqual(run('verify'), 'verified 24')
            self.assertGreater(peak1, 0)
            self.assertGreater(peak2, 0)


if __name__ == '__main__':
    unittest.main()
