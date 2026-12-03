import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from replica import Record, Release, Replica, ReplicationRejected
from test_repair import seed

MEMBERS = ('primary', 'standby')
PROJECT = str(Path(__file__).resolve().parent)
BODY = 256 * 1024


def manifest_bytes(mapping):
    """mapping: {read_name: (ordinary_key, body)} -> manifest JSON bytes."""
    return json.dumps(
        {name: [key, len(body), hashlib.sha256(body).hexdigest()]
         for name, (key, body) in mapping.items()},
        separators=(',', ':')).encode('utf-8')


def run_script(script, *args):
    return subprocess.run([sys.executable, '-I', '-B', str(script), *map(str, args)],
                          capture_output=True, text=True)


class ScenarioOneTests(unittest.TestCase):
    """Acceptance scenario 1: A enabled, B not ready, callback drift, switch."""

    def test_full_switch_flow_with_pinned_views_and_repeat(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            p_path, s_path = tmp / 'p.db', tmp / 's.db'
            primary = Replica(p_path, 'primary', members=MEMBERS)
            standby = Replica(s_path, 'standby', members=MEMBERS)

            a_renderer = b'A' * 64
            a_route = b''
            b_renderer = b'B' * 64          # same length as A, different bytes
            b_route = b'R' * 32

            a_manifest = manifest_bytes({
                'renderer': ('cfg.renderer', a_renderer),
                'route': ('cfg.route', a_route)})
            b_manifest = manifest_bytes({
                'renderer': ('cfg.renderer', b_renderer),
                'route': ('cfg.route', b_route)})

            rel_a = standby.publish_release(
                (), (('runtime.manifest', a_manifest),))
            self.assertEqual(rel_a.revision, (1, 'standby'))
            standby.put('cfg.renderer', a_renderer)
            standby.put('cfg.route', a_route)  # empty bytes is a live body

            rev_a, changed = standby.activate_runtime()
            self.assertEqual((rev_a, changed), (rel_a.revision, True))

            # The application keeps one A view open across the whole B switch.
            old_cm = standby.open_runtime()
            old_rev, old_read = old_cm.__enter__()
            self.assertEqual(old_rev, rel_a.revision)
            self.assertEqual(old_read('renderer'), a_renderer)
            self.assertEqual(old_read('route'), b'')

            # B manifest arrives first; locally renderer is same-length/different
            # and route's ordinary key has been deleted.
            rel_b = standby.publish_release(
                (), (('runtime.manifest', b_manifest),))
            self.assertEqual(rel_b.revision, (2, 'standby'))
            standby.delete('cfg.route')
            self.assertEqual(
                standby.read_release(('runtime.manifest',))['runtime.manifest'],
                (rel_b.revision, b_manifest))

            with self.assertRaises(ReplicationRejected) as caught:
                standby.activate_runtime()
            self.assertEqual(caught.exception.reason, 'runtime_not_ready')

            # A newly opened context still reads the complete A configuration.
            with standby.open_runtime() as (rev, read):
                self.assertEqual(rev, rel_a.revision)
                self.assertEqual(read('renderer'), a_renderer)
                self.assertEqual(read('route'), b'')

            # Repair aligns B's two ordinary keys from the primary source.
            seed(p_path, 'primary', [
                Record('cfg.renderer', 10, 'primary', b_renderer),
                Record('cfg.route', 11, 'primary', b_route),
            ], clock=11)
            tick, count = standby.repair_from(primary.open_repair)
            self.assertEqual((tick, count), (11, 2))
            self.assertEqual(standby.get('cfg.renderer'), b_renderer)
            self.assertEqual(standby.get('cfg.route'), b_route)

            # The activation with a hand-off callback: another instance changes
            # the renderer body; the callback still reads A; the switch aborts.
            def before_switch():
                other = Replica(s_path, 'standby', members=MEMBERS)
                self.assertEqual(other.put('cfg.renderer', b'X' * 64).tick, 12)
                self.assertEqual(other.get('cfg.renderer'), b'X' * 64)
                self.assertEqual(old_read('renderer'), a_renderer)
                with standby.open_runtime() as (rev, read):
                    self.assertEqual(rev, rel_a.revision)
                    self.assertEqual(read('route'), b'')

            with self.assertRaises(ReplicationRejected) as caught:
                standby.activate_runtime(before_switch=before_switch)
            self.assertEqual(caught.exception.reason, 'runtime_changed')

            # Runtime stays A; the independent instance's write is retained.
            with standby.open_runtime() as (rev, read):
                self.assertEqual(rev, rel_a.revision)
                self.assertEqual(read('renderer'), a_renderer)
                self.assertEqual(read('route'), b'')
            self.assertEqual(standby.get('cfg.renderer'), b'X' * 64)

            # Bodies are brought back to B content and B enables successfully.
            standby.put('cfg.renderer', b_renderer)
            rev_b, changed = standby.activate_runtime()
            self.assertEqual((rev_b, changed), (rel_b.revision, True))

            # The pre-B context is pinned to A; a fresh context reads all of B.
            self.assertEqual(old_rev, rel_a.revision)
            self.assertEqual(old_read('renderer'), a_renderer)
            self.assertEqual(old_read('route'), b'')
            old_cm.__exit__(None, None, None)

            with standby.open_runtime() as (rev, read):
                self.assertEqual(rev, rel_b.revision)
                self.assertEqual(read('renderer'), b_renderer)
                self.assertEqual(read('route'), b_route)
                self.assertIsNone(read('never-declared'))

            # Rewriting B's keys with identical bytes (new stamps) and
            # re-activating returns the original revision with changed=False
            # and never re-validates the ordinary keys.
            standby.put('cfg.renderer', b_renderer)
            standby.put('cfg.route', b_route)
            self.assertEqual(standby.activate_runtime(), (rel_b.revision, False))

            # Reopen from disk: B is fully readable with no live Replica state.
            reopened = Replica(s_path, 'standby', members=MEMBERS)
            with reopened.open_runtime() as (rev, read):
                self.assertEqual(rev, rel_b.revision)
                self.assertEqual(read('renderer'), b_renderer)
                self.assertEqual(read('route'), b_route)


RUNTIME_EXIT = '''\
import os, sys
sys.path.insert(0, __PROJECT__)
from replica import Replica
path = sys.argv[1]
db = Replica(path, 'standby', members=('primary', 'standby'))
def before_switch():
    os._exit(9)
db.activate_runtime(before_switch=before_switch)
'''


class ScenarioTwoTests(unittest.TestCase):
    """Acceptance scenario 2: process exit, late re-judgement, rebuild survival."""

    def test_exit_in_callback_then_rejudge_revert_and_rebuild(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            s_path, p_path = tmp / 's.db', tmp / 'p.db'
            s = Replica(s_path, 'standby', members=MEMBERS)
            primary = Replica(p_path, 'primary', members=MEMBERS)

            a_r = b'A' * 16
            a_route = b''
            b_r = b'B' * 16
            b_route = b'R' * 8
            a_json = manifest_bytes({
                'renderer': ('cfg.renderer', a_r),
                'route': ('cfg.route', a_route)})
            b_json = manifest_bytes({
                'renderer': ('cfg.renderer', b_r),
                'route': ('cfg.route', b_route)})
            c_json = b_json  # follow-up manifest has identical conditions to B

            # Release graph replayed in (tick, node) order:
            #  A(1,p) unconditional writes manifest A and gate=(1,p)
            #  B(3,p) checks gate=(1,p), writes gate=(3,p) and manifest B
            #  C(4,p) checks gate=(3,p), writes manifest C (same body specs)
            #  L(2,p) arrives late, checks manifest==A and rewrites gate=(2,p);
            #  replay then blocks B (gate moved) and C (expected B's gate).
            rel_a = Release(1, 'primary', (), (
                ('gate', b'gA'), ('runtime.manifest', a_json)))
            rel_b = Release(3, 'primary', (('gate', (1, 'primary')),), (
                ('gate', b'gB'), ('runtime.manifest', b_json)))
            rel_c = Release(4, 'primary', (('gate', (3, 'primary')),), (
                ('runtime.manifest', c_json),))
            rel_late = Release(2, 'primary',
                                (('runtime.manifest', (1, 'primary')),),
                                (('gate', b'gL'),))

            self.assertEqual(s.merge_releases('primary', iter([rel_a])), 1)
            s.put('cfg.renderer', a_r)
            s.put('cfg.route', a_route)
            rev_a, changed = s.activate_runtime()
            self.assertEqual((rev_a, changed), ((1, 'primary'), True))

            # B bodies are complete locally; B is the winning manifest.
            s.put('cfg.renderer', b_r)
            s.put('cfg.route', b_route)
            self.assertEqual(s.merge_releases('primary', iter([rel_b])), 1)
            self.assertEqual(
                s.read_release(('runtime.manifest',))['runtime.manifest'][0],
                (3, 'primary'))

            # An independent process enters B's callback and exits before switch.
            script = tmp / 'runtime_exit.py'
            script.write_text(RUNTIME_EXIT.replace('__PROJECT__', repr(PROJECT)))
            proc = run_script(script, s_path)
            self.assertEqual(proc.returncode, 9, proc.stderr + proc.stdout)

            # The process died inside the callback, before the switch: no B
            # version or body was persisted by the attempt, and A is the only
            # enabled version with its two distinct content rows.
            with sqlite3.connect(s_path) as conn:
                self.assertEqual(
                    conn.execute('SELECT tick,node FROM runtime_current').fetchone(),
                    (1, 'primary'))
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_versions').fetchone()[0], 1)
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_bodies').fetchone()[0], 2)

            reopened = Replica(s_path, 'standby', members=MEMBERS)
            with reopened.open_runtime() as (rev, read):
                self.assertEqual(rev, (1, 'primary'))
                self.assertEqual(read('renderer'), a_r)
                self.assertEqual(read('route'), b'')

            # B can be enabled again in the parent process.
            rev_b, changed = reopened.activate_runtime()
            self.assertEqual((rev_b, changed), ((3, 'primary'), True))
            b_cm = reopened.open_runtime()
            b_rev, b_read = b_cm.__enter__()
            self.assertEqual(b_rev, (3, 'primary'))
            self.assertEqual(b_read('renderer'), b_r)
            self.assertEqual(b_read('route'), b_route)

            # The follow-up C is ready with the same conditions as B.
            self.assertEqual(reopened.merge_releases('primary', iter([rel_c])), 1)
            self.assertEqual(
                reopened.read_release(('runtime.manifest',))['runtime.manifest'][0],
                (4, 'primary'))

            def late_rejudge():
                other = Replica(s_path, 'standby', members=MEMBERS)
                self.assertEqual(other.merge_releases('primary', iter([rel_late])), 1)
                state = other.read_release(('runtime.manifest', 'gate'))
                self.assertEqual(state['runtime.manifest'],
                                 ((1, 'primary'), a_json))
                self.assertEqual(state['gate'], ((2, 'primary'), b'gL'))
                # The application's B view keeps serving the complete B config.
                self.assertEqual(b_read('renderer'), b_r)
                self.assertEqual(b_read('route'), b_route)

            with self.assertRaises(ReplicationRejected) as caught:
                reopened.activate_runtime(before_switch=late_rejudge)
            self.assertEqual(caught.exception.reason, 'runtime_changed')

            # Still reading B everywhere; the pinned B context is unaffected.
            with reopened.open_runtime() as (rev, read):
                self.assertEqual(rev, (3, 'primary'))
                self.assertEqual(read('renderer'), b_r)
                self.assertEqual(read('route'), b_route)
            self.assertEqual(b_read('renderer'), b_r)

            # Restore A bodies and actually switch back to A.
            reopened.put('cfg.renderer', a_r)
            reopened.put('cfg.route', a_route)
            rev_a2, changed = reopened.activate_runtime()
            self.assertEqual((rev_a2, changed), ((1, 'primary'), True))
            self.assertEqual(b_read('renderer'), b_r)  # old B context pinned
            b_cm.__exit__(None, None, None)

            a_cm = reopened.open_runtime()
            a_rev, a_read = a_cm.__enter__()
            self.assertEqual(a_rev, (1, 'primary'))
            self.assertEqual(a_read('renderer'), a_r)

            # Normal primary reclaim then standby rebuild replaces the ordinary
            # key set with a completely different one; the enabled A runtime
            # config survives because its bodies live in the runtime store.
            primary.put('rebuilt.keep', b'k')
            primary.put('rebuilt.gone', b'x')
            primary.delete('rebuilt.gone')
            self.assertEqual(primary.compact(), (2, 1))
            with primary.open_rebuild() as (header, records):
                self.assertEqual(reopened.install_rebuild(header, records), 2)

            # The context opened before the rebuild still reads A.
            self.assertEqual(a_read('renderer'), a_r)
            self.assertEqual(a_read('route'), b'')
            a_cm.__exit__(None, None, None)

            again = Replica(s_path, 'standby', members=MEMBERS)
            with again.open_runtime() as (rev, read):
                self.assertEqual(rev, (1, 'primary'))
                self.assertEqual(read('renderer'), a_r)
                self.assertEqual(read('route'), b'')

            # Ordinary keys now match the rebuilt primary snapshot, whose set
            # no longer contains any of the manifest's ordinary keys.
            self.assertEqual(again.get('rebuilt.keep'), b'k')
            self.assertIsNone(again.get('rebuilt.gone'))
            self.assertIsNone(again.get('cfg.renderer'))
            self.assertIsNone(again.get('cfg.route'))
            # Release state follows the re-judged graph independently.
            state = again.read_release(('runtime.manifest', 'gate'))
            self.assertEqual(state['runtime.manifest'], ((1, 'primary'), a_json))
            self.assertEqual(state['gate'], ((2, 'primary'), b'gL'))
            self.assertEqual(again.release_status(rel_a.revision), 'applied')
            self.assertEqual(again.release_status(rel_late.revision), 'applied')
            self.assertEqual(again.release_status(rel_b.revision), 'blocked')
            self.assertEqual(again.release_status(rel_c.revision), 'blocked')

            # A and B/C share no content; the interrupted B attempt left no
            # duplicate copies and the identical C conditions added no bodies.
            # A was re-enabled later via an upsert of its existing version row.
            with sqlite3.connect(s_path) as conn:
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_bodies').fetchone()[0], 4)
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_versions').fetchone()[0], 2)


class RuntimeValidationTests(unittest.TestCase):
    def _db(self, tmp, name='rt.db', node='primary'):
        return Replica(Path(tmp) / name, node, members=MEMBERS)

    def test_unmanaged_rejects_runtime_entries(self):
        with TemporaryDirectory() as tmp:
            plain = Replica(Path(tmp) / 'plain.db', 'solo')
            with self.assertRaises(ValueError):
                plain.activate_runtime()
            with self.assertRaises(ValueError):
                with plain.open_runtime():
                    pass

    def test_missing_manifest_and_deleted_manifest(self):
        with TemporaryDirectory() as tmp:
            db = self._db(tmp)
            with self.assertRaises(ReplicationRejected) as caught:
                db.activate_runtime()
            self.assertEqual(caught.exception.reason, 'runtime_no_manifest')

            good = manifest_bytes({'n': ('k', b'v')})
            rel = db.publish_release((), (('runtime.manifest', good),))
            db.put('k', b'v')
            self.assertEqual(db.activate_runtime(), (rel.revision, True))

            db.publish_release((), (('runtime.manifest', None),))
            with self.assertRaises(ReplicationRejected) as caught:
                db.activate_runtime()
            self.assertEqual(caught.exception.reason, 'runtime_no_manifest')
            # The enabled configuration remains readable.
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, rel.revision)
                self.assertEqual(read('n'), b'v')

    def test_invalid_manifests_are_rejected_without_changing_state(self):
        digest = '0' * 64
        bad_documents = [
            b'not json',
            b'[]',
            b'"a string"',
            b'42',
            b'null',
            b'{"a": ["k", 1, "ABCDEF' + b'0' * 58 + b'"]}',      # uppercase
            ('{"a": ["k", 1, "%s"]}' % ('g' * 64)).encode(),      # non-hex
            ('{"a": ["k", 1, "%s"]}' % digest[:63]).encode(),     # short digest
            b'{"a": ["k", true, "' + digest.encode() + b'"]}',      # bool size
            b'{"a": ["k", -1, "' + digest.encode() + b'"]}',        # negative
            b'{"a": ["k", 262145, "' + digest.encode() + b'"]}',  # too large
            b'{"a": ["k", 1.5, "' + digest.encode() + b'"]}',     # float size
            b'{"a": ["k", "1", "' + digest.encode() + b'"]}',       # string size
            b'{"a": ["k", 1]}',                                    # arity 2
            b'{"a": ["k", 1, "' + digest.encode() + b'", "x"]}',   # arity 4
            b'{"a": "nope"}',
            b'{"' + b'x' * 129 + b'": ["k", 0, "' + digest.encode() + b'"]}',
            b'{"a": ["' + b'k' * 129 + b'", 0, "' + digest.encode() + b'"]}',
            b'{"a": ["k", 0, "' + digest.encode() + b'"], '
            b'"a": ["k", 0, "' + ('1' * 64).encode() + b'"]}',    # dup name
            b'{"a": "\xff"}',                                      # non-UTF-8
        ]
        with TemporaryDirectory() as tmp:
            db = self._db(tmp, 'good.db')
            good = manifest_bytes({'n': ('k', b'good')})
            rel = db.publish_release((), (('runtime.manifest', good),))
            db.put('k', b'good')
            self.assertEqual(db.activate_runtime(), (rel.revision, True))
            for index, raw in enumerate(bad_documents):
                path = Path(tmp) / ('bad%d.db' % index)
                bad = Replica(path, 'primary', members=MEMBERS)
                bad.publish_release((), (('runtime.manifest', raw),))
                with self.assertRaises(ReplicationRejected) as caught:
                    bad.activate_runtime()
                self.assertEqual(caught.exception.reason,
                                 'runtime_invalid_manifest', raw[:40])
                with bad.open_runtime() as (rev, _read):
                    self.assertIsNone(rev)
            # The good database is untouched by the bad documents.
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, rel.revision)
                self.assertEqual(read('n'), b'good')

            # More than 512 members.
            big = json.dumps({'n%04d' % i: ['k%04d' % i, 0, digest]
                              for i in range(513)}).encode()
            db.publish_release((), (('runtime.manifest', big),))
            with self.assertRaises(ReplicationRejected) as caught:
                db.activate_runtime()
            self.assertEqual(caught.exception.reason, 'runtime_invalid_manifest')

    def test_not_ready_variants_and_empty_object(self):
        with TemporaryDirectory() as tmp:
            db = self._db(tmp)
            digest = hashlib.sha256(b'v').hexdigest()
            # Missing ordinary key.
            db.publish_release((), (('runtime.manifest', json.dumps(
                {'a': ['k', 1, digest]}).encode()),))
            with self.assertRaises(ReplicationRejected) as caught:
                db.activate_runtime()
            self.assertEqual(caught.exception.reason, 'runtime_not_ready')

            # Tombstone.
            db.put('k', b'v')
            db.delete('k')
            with self.assertRaises(ReplicationRejected) as caught:
                db.activate_runtime()
            self.assertEqual(caught.exception.reason, 'runtime_not_ready')

            # Same length but different bytes.
            db.put('k', b'w')
            with self.assertRaises(ReplicationRejected) as caught:
                db.activate_runtime()
            self.assertEqual(caught.exception.reason, 'runtime_not_ready')

            # Correct body enables; empty object is a valid empty config.
            db.put('k', b'v')
            rev, changed = db.activate_runtime()
            self.assertEqual((rev, changed), ((1, 'primary'), True))

            db.publish_release((), (('runtime.manifest', b'{}'),))
            rev_empty, changed = db.activate_runtime()
            self.assertEqual((rev_empty, changed), ((2, 'primary'), True))
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, (2, 'primary'))
                self.assertIsNone(read('anything'))
                with self.assertRaises(ValueError):
                    read('')
                with self.assertRaises(ValueError):
                    read('z' * 129)
                with self.assertRaises(ValueError):
                    read(123)

    def test_multiple_names_share_one_content_and_dedup_rows(self):
        with TemporaryDirectory() as tmp:
            db = self._db(tmp)
            body = b'same-body' * 100
            mj = manifest_bytes({
                'renderer': ('shared.key', body),
                'route': ('shared.key', body),
                'alias': ('other.key', body),
            })
            db.publish_release((), (('runtime.manifest', mj),))
            db.put('shared.key', body)
            db.put('other.key', body)
            self.assertEqual(db.activate_runtime()[1], True)
            with db.open_runtime() as (rev, read):
                for name in ('renderer', 'route', 'alias'):
                    self.assertEqual(read(name), body)
            with sqlite3.connect(Path(tmp) / 'rt.db') as conn:
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_bodies').fetchone()[0], 1)

    def test_callback_oserror_propagates_and_is_called_once(self):
        with TemporaryDirectory() as tmp:
            db = self._db(tmp)
            db.put('k', b'v')
            rel = db.publish_release(
                (), (('runtime.manifest', manifest_bytes({'n': ('k', b'v')})),))
            db.activate_runtime()
            calls = []

            def cb():
                calls.append(1)
                raise OSError('disk gone')

            # Already enabled revision: callback is not invoked on the fast path.
            self.assertEqual(db.activate_runtime(before_switch=cb),
                             (rel.revision, False))
            self.assertEqual(calls, [])

            # A new target revision with a failing callback leaves A enabled.
            db.put('k', b'w')
            new_manifest = manifest_bytes({'n': ('k', b'w')})
            rel2 = db.publish_release(
                (), (('runtime.manifest', new_manifest),))
            with self.assertRaises(OSError):
                db.activate_runtime(before_switch=cb)
            self.assertEqual(len(calls), 1)
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, rel.revision)
                self.assertEqual(read('n'), b'v')
            # Retry without callback succeeds.
            self.assertEqual(db.activate_runtime(), (rel2.revision, True))

    def test_callback_can_change_target_revision_and_aborts(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'rt.db'
            db = Replica(path, 'primary', members=MEMBERS)
            db.put('k', b'v1')
            m1 = manifest_bytes({'n': ('k', b'v1')})
            rel1 = db.publish_release((), (('runtime.manifest', m1),))
            self.assertEqual(db.activate_runtime(), (rel1.revision, True))

            db.put('k', b'v2')
            m2 = manifest_bytes({'n': ('k', b'v2')})
            rel2 = db.publish_release((), (('runtime.manifest', m2),))

            def cb():
                other = Replica(path, 'primary', members=MEMBERS)
                other.put('k', b'v3')
                m3 = manifest_bytes({'n': ('k', b'v3')})
                cb.rel3 = other.publish_release(
                    (), (('runtime.manifest', m3),)).revision  # type: ignore[attr-defined]

            # Admission confirms rel2/v2; the callback publishes a newer winner
            # and rewrites the key, so the final revision check aborts.
            with self.assertRaises(ReplicationRejected) as caught:
                db.activate_runtime(before_switch=cb)
            self.assertEqual(caught.exception.reason, 'runtime_changed')
            self.assertEqual(cb.rel3, (3, 'primary'))  # type: ignore[attr-defined]
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, rel1.revision)
                self.assertEqual(read('n'), b'v1')
            # The callback's committed writes remain.
            self.assertEqual(db.get('k'), b'v3')

    def test_contexts_pin_revision_and_survive_ordinary_mutations(self):
        with TemporaryDirectory() as tmp:
            db = self._db(tmp)
            db.put('k', b'A')
            rel_a = db.publish_release(
                (), (('runtime.manifest', manifest_bytes({'n': ('k', b'A')})),))
            db.activate_runtime()
            old_cm = db.open_runtime()
            old_rev, old_read = old_cm.__enter__()

            db.put('k', b'B')
            rel_b = db.publish_release(
                (), (('runtime.manifest', manifest_bytes({'n': ('k', b'B')})),))
            db.activate_runtime()

            self.assertEqual(old_rev, rel_a.revision)
            self.assertEqual(old_read('n'), b'A')
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, rel_b.revision)
                self.assertEqual(read('n'), b'B')
            # Deletion and an ordinary reclaim do not touch the pinned version.
            db.delete('k')
            self.assertEqual(db.compact(), (2, 1))
            self.assertEqual(old_read('n'), b'A')
            old_cm.__exit__(None, None, None)
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, rel_b.revision)
                self.assertEqual(read('n'), b'B')

    def test_same_bytes_rewritten_under_new_stamp_in_callback_still_switches(self):
        with TemporaryDirectory() as tmp:
            db = self._db(tmp)
            body = b'unchanged-body' * 50
            db.put('k', body)
            rel = db.publish_release(
                (), (('runtime.manifest', manifest_bytes({'n': ('k', body)})),))

            def cb():
                # A new ordinary-key revision with identical bytes must not
                # block the switch: only length and digest are compared.
                db.put('k', body)

            self.assertEqual(db.activate_runtime(before_switch=cb),
                             (rel.revision, True))
            with db.open_runtime() as (rev, read):
                self.assertEqual(rev, rel.revision)
                self.assertEqual(read('n'), body)

    def test_concurrent_activation_is_rejected_by_lock(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'lock.db'
            db = Replica(path, 'primary', members=MEMBERS)
            db.put('k', b'v')
            db.publish_release(
                (), (('runtime.manifest', manifest_bytes({'n': ('k', b'v')})),))
            entered = threading.Event()
            proceed = threading.Event()
            outcome = {}

            def worker():
                def cb():
                    entered.set()
                    proceed.wait(10)
                try:
                    outcome['result'] = db.activate_runtime(before_switch=cb)
                except BaseException as exc:  # pragma: no cover - failure path
                    outcome['error'] = exc

            thread = threading.Thread(target=worker)
            thread.start()
            self.assertTrue(entered.wait(10))
            other = Replica(path, 'primary', members=MEMBERS)
            with self.assertRaises(ValueError):
                other.activate_runtime()
            proceed.set()
            thread.join(10)
            self.assertFalse(thread.is_alive())
            self.assertNotIn('error', outcome, outcome.get('error'))
            self.assertEqual(outcome['result'], ((1, 'primary'), True))


HEAVY_RUNTIME = '''\
import hashlib, json, os, resource, sys, threading, time
sys.path.insert(0, __PROJECT__)
resource.setrlimit(resource.RLIMIT_AS, (72 * 1024 * 1024, 72 * 1024 * 1024))
from replica import Replica
root = sys.argv[1]
BODY = 256 * 1024
N = 384

def body_i(i):
    return i.to_bytes(4, 'big') * (BODY // 4)

def used():
    total = 0
    for name in os.listdir(root):
        p = os.path.join(root, name)
        try:
            if os.path.isfile(p):
                total += os.path.getsize(p)
        except OSError:
            pass
    return total

r = Replica(os.path.join(root, 'rt.db'), 'standby', members=('primary', 'standby'))
rev, changed = r.activate_runtime()
assert changed is True and rev == (1, 'standby'), (rev, changed)
cm = r.open_runtime()
old_rev, old_read = cm.__enter__()
assert old_rev == rev
for i in range(N):
    b = old_read('n%03d' % i)
    assert b is not None and len(b) == BODY, i
    assert hashlib.sha256(b).hexdigest() == hashlib.sha256(body_i(i)).hexdigest(), i

with open(os.path.join(root, 'v1.ready'), 'w') as fh:
    fh.write('ready')
deadline = time.time() + 180
while not os.path.exists(os.path.join(root, 'v2.go')) and time.time() < deadline:
    time.sleep(0.02)
assert os.path.exists(os.path.join(root, 'v2.go'))

state = {'stop': False, 'peak': 0}
def meter():
    while not state['stop']:
        state['peak'] = max(state['peak'], used())
        time.sleep(0.002)
th = threading.Thread(target=meter)
base = used()
th.start()
rev2, changed2 = r.activate_runtime()
state['stop'] = True
th.join()
peak = state['peak']
final = used()
assert changed2 is True and rev2 == (2, 'standby'), (rev2, changed2)

for i in (0, 1, 2, 100, 383):
    b = old_read('n%03d' % i)
    assert hashlib.sha256(b).hexdigest() == hashlib.sha256(body_i(i)).hexdigest(), ('old', i)
cm.__exit__(None, None, None)

new0 = bytes([0x5a]) * BODY
new1 = bytes([0xa5]) * BODY
with r.open_runtime() as (nr, nread):
    assert nr == (2, 'standby')
    assert nread('n000') == new0
    assert nread('n001') == new1
    for i in range(2, N):
        b = nread('n%03d' % i)
        assert hashlib.sha256(b).hexdigest() == hashlib.sha256(body_i(i)).hexdigest(), ('new', i)

report = {'peak_delta': peak - base, 'final_delta': final - base,
          'base': base, 'peak': peak, 'final': final, 'verified': N}
with open(os.path.join(root, 'report.json'), 'w') as fh:
    json.dump(report, fh)
print('heavy-runtime ok', json.dumps(report))
'''


class DemoRuntimeTests(unittest.TestCase):
    def test_demo_runtime_walkthrough(self):
        from demo import runtime_config
        with TemporaryDirectory() as tmp:
            self.assertEqual(
                runtime_config(Path(tmp)), ((1, 'primary'), (2, 'primary')))


class HeavyRuntimeTests(unittest.TestCase):
    N = 384
    BODY = BODY

    def test_96mib_config_under_72mib_address_space_and_disk_budget(self):
        with TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            data = tmp / 'data'
            data.mkdir()
            script = tmp / 'heavy_runtime.py'
            script.write_text(HEAVY_RUNTIME.replace('__PROJECT__', repr(PROJECT)))

            def body_i(i):
                return i.to_bytes(4, 'big') * (self.BODY // 4)

            records = [
                Record('b%03d' % i, i + 1, 'standby', body_i(i))
                for i in range(self.N)]
            seed(data / 'rt.db', 'standby', records, clock=self.N)

            def v_manifest(changed):
                items = {}
                for i in range(self.N):
                    body = changed.get(i, body_i(i))
                    items['n%03d' % i] = [
                        'b%03d' % i, len(body),
                        hashlib.sha256(body).hexdigest()]
                return json.dumps(items, separators=(',', ':')).encode()

            publisher = Replica(data / 'rt.db', 'standby', members=MEMBERS)
            rel1 = publisher.publish_release(
                (), (('runtime.manifest', v_manifest({})),))
            self.assertEqual(rel1.revision, (1, 'standby'))
            del publisher

            proc = subprocess.Popen(
                [sys.executable, '-I', '-B', str(script), str(data)],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            try:
                deadline = time.time() + 180
                while not (data / 'v1.ready').exists() and time.time() < deadline:
                    if proc.poll() is not None:
                        out = proc.stdout.read() if proc.stdout else ''
                        self.fail('heavy script exited early:\n' + out)
                    time.sleep(0.02)
                self.assertTrue((data / 'v1.ready').exists())

                new0 = bytes([0x5a]) * self.BODY
                new1 = bytes([0xa5]) * self.BODY
                updater = Replica(data / 'rt.db', 'standby', members=MEMBERS)
                updater.put('b000', new0)
                updater.put('b001', new1)
                rel2 = updater.publish_release(
                    (), (('runtime.manifest', v_manifest({0: new0, 1: new1})),))
                self.assertEqual(rel2.revision, (2, 'standby'))
                del updater
                (data / 'v2.go').write_text('go')

                out, _ = proc.communicate(timeout=300)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
            self.assertEqual(proc.returncode, 0, out)
            self.assertIn('heavy-runtime ok', out)

            report = json.loads((data / 'report.json').read_text())
            new_target_bytes = 2 * self.BODY
            budget = new_target_bytes + 12 * 1024 * 1024
            self.assertLessEqual(report['peak_delta'], budget, report)
            self.assertGreaterEqual(report['verified'], self.N)

            with sqlite3.connect(data / 'rt.db') as conn:
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_bodies').fetchone()[0],
                    self.N + 2)  # 384 distinct V1 contents + 2 changed contents
                self.assertEqual(
                    conn.execute('SELECT tick,node FROM runtime_current').fetchone(),
                    (2, 'standby'))
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_entries '
                                 'WHERE rev_tick=1 AND rev_node=\'standby\'')
                    .fetchone()[0], self.N)
                self.assertEqual(
                    conn.execute('SELECT COUNT(*) FROM runtime_entries '
                                 'WHERE rev_tick=2 AND rev_node=\'standby\'')
                    .fetchone()[0], self.N)


if __name__ == '__main__':
    unittest.main()
