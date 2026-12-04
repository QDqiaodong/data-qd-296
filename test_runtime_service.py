"""Acceptance tests for the hot-reloading runtime socket service.

The scenarios drive a real ``AF_UNIX`` listener end to end: real worker
subprocesses, real backpressure on a constrained send buffer, half-closed
senders, capacity rejection and process takeovers with hand-off callbacks.
"""
import base64
import hashlib
import json
import os
import select
import signal
import socket
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from replica import Replica, ReplicationRejected
from runtime_service import RuntimeService

MEMBERS = ('primary', 'standby')
BODY = 256 * 1024
SOCKET_BUFFER = 4096


def manifest_bytes(mapping):
    """mapping: {read_name: (ordinary_key, body)} -> manifest JSON bytes."""
    return json.dumps(
        {name: [key, len(body), hashlib.sha256(body).hexdigest()]
         for name, (key, body) in mapping.items()},
        separators=(',', ':')).encode()


def publish(db, bodies):
    """Publish a runtime.manifest release over read names -> bodies."""
    manifest = manifest_bytes({name: ('cfg.' + name, body)
                               for name, body in bodies.items()})
    return db.publish_release(
        (), (('runtime.manifest', manifest),)).revision


def fill_bodies(db, bodies):
    for name, body in bodies.items():
        db.put('cfg.' + name, body)


def recvn(sock, size):
    chunks = []
    remaining = size
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError('unexpected eof')
        chunks.append(chunk)
        remaining -= len(chunk)
    return b''.join(chunks)


def read_frame(sock):
    length = int.from_bytes(recvn(sock, 4), 'big')
    return json.loads(recvn(sock, length).decode())


def send_hello(sock, revision):
    raw = json.dumps({'revision': list(revision)}).encode('utf-8')
    sock.sendall(len(raw).to_bytes(4, 'big') + raw)


def send_request(sock, name):
    raw = name.encode('utf-8')
    assert 1 <= len(raw) <= 128
    sock.sendall(len(raw).to_bytes(2, 'big') + raw)


def open_session(socket_path, revision):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(str(socket_path))
    send_hello(sock, revision)
    return sock


def wait_until(predicate, timeout=5.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def readable(sock):
    return bool(select.select([sock], [], [], 0.0)[0])


class ServiceAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db_path = self.tmp / 'app.db'
        self.socket_path = self.tmp / 'runtime.sock'
        self.db = Replica(self.db_path, 'standby', members=MEMBERS)

    def tearDown(self):
        self._tmp.cleanup()

    @staticmethod
    def _body(label, size=BODY):
        return bytes([label & 0xff]) * size

    def _independent(self):
        return Replica(self.db_path, 'standby', members=MEMBERS)

    # --------------------------------------------------------- startup rules

    def test_unready_service_rejects_without_leaving_a_socket(self):
        # No activation has happened: startup must refuse and must not leave
        # behind the socket path it tried to create.
        path = self.tmp / 'unready.sock'
        with self.assertRaises(ReplicationRejected) as caught:
            with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                                socket_path=path):
                pass
        self.assertEqual(caught.exception.reason, 'runtime_service_unready')
        self.assertFalse(path.exists())

    def test_existing_socket_path_is_preserved_and_reported(self):
        self.socket_path.write_text('occupied')
        with self.assertRaises(OSError):
            RuntimeService(self.db_path, 'standby', members=MEMBERS,
                           socket_path=self.socket_path)
        self.assertEqual(self.socket_path.read_text(), 'occupied')

    def test_send_buffer_validation(self):
        for bad in (4095, 65537, '8192', 8192.0, True):
            with self.assertRaises((ValueError, TypeError)):
                RuntimeService(self.db_path, 'standby', members=MEMBERS,
                               socket_path=self.socket_path, send_buffer=bad)

    # ------------------------------------------------------- full acceptance

    def test_full_takeover_scenario_with_backpressure_and_capacity(self):
        db = self.db
        body_a, empty_a = self._body(0x41), b''
        body_b = {'big': self._body(0x42), 'empty': b'B-empty'}
        body_c = {'big': self._body(0x43), 'empty': b'C-empty'}
        body_d = {'big': self._body(0x44), 'empty': b'D-empty'}

        # A is the only enabled configuration when the service starts.
        rev_a = publish(db, {'big': body_a, 'empty': empty_a})
        fill_bodies(db, {'big': body_a, 'empty': empty_a})
        self.assertEqual(db.activate_runtime()[0], rev_a)

        # B is published and fully prepared but not yet enabled.
        rev_b = publish(db, body_b)
        fill_bodies(db, body_b)

        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path,
                            send_buffer=SOCKET_BUFFER) as service:
            # Old A connection: request the 256 KiB body but never read it so
            # the constrained send buffer applies backpressure; then send only
            # the first length byte of the second request, which stays a
            # half-sent fragment across the whole takeover.
            old = open_session(self.socket_path, rev_a)
            send_request(old, 'big')
            self.assertTrue(wait_until(lambda: readable(old)))
            old.sendall(len('empty').to_bytes(2, 'big')[:1])

            # Enable B through an independent instance before the first reload.
            self.assertEqual(self._independent().activate_runtime()[0], rev_b)

            # First reload: the candidate pins B; the callback kills that real
            # candidate process and waits for confirmation of its exit.
            def kill_candidate(pid, revision):
                self.assertEqual(revision, rev_b)
                os.kill(pid, signal.SIGKILL)
                self.assertTrue(wait_until(
                    lambda: service._candidate is None
                    or service._candidate.proc.poll() is not None))

            with self.assertRaises(ReplicationRejected) as caught:
                service.reload(before_promote=kill_candidate)
            self.assertEqual(caught.exception.reason, 'runtime_worker_failed')
            self.assertTrue(wait_until(
                lambda: service._candidate is None and
                all(not w.draining for w in service._workers)))

            # A new connection over the same fixed socket still reads A.
            probe = open_session(self.socket_path, rev_a)
            send_request(probe, 'big')
            frame = read_frame(probe)
            self.assertEqual(frame['revision'], list(rev_a))
            self.assertEqual(base64.b64decode(frame['body']), body_a)
            probe.close()

            # Prepare C; the second reload's candidate pins B, and the callback
            # enables C, so the hand-off revision check must reject.
            rev_c = publish(db, body_c)
            fill_bodies(db, body_c)

            def drift_to_c(pid, revision):
                self.assertEqual(revision, rev_b)
                # During the callback the original socket still admits A.
                inner = open_session(self.socket_path, rev_a)
                send_request(inner, 'empty')
                frame = read_frame(inner)
                self.assertEqual(frame['revision'], list(rev_a))
                self.assertEqual(base64.b64decode(frame['body']), empty_a)
                inner.close()
                enabled = self._independent().activate_runtime()[0]
                self.assertEqual(enabled, rev_c)

            with self.assertRaises(ReplicationRejected) as caught:
                service.reload(before_promote=drift_to_c)
            self.assertEqual(caught.exception.reason, 'runtime_service_changed')
            with self._independent().open_runtime() as (rev, _read):
                self.assertEqual(rev, rev_c)

            # The old session survived both failed takeovers.
            self.assertTrue(readable(old))

            # Successful takeover: the candidate now pins C.
            self.assertEqual(service.reload(), rev_c)

            # A new connection over the same socket reads the real C bytes.
            new_conn = open_session(self.socket_path, rev_c)
            send_request(new_conn, 'big')
            frame = read_frame(new_conn)
            self.assertEqual(frame['revision'], list(rev_c))
            self.assertEqual(base64.b64decode(frame['body']), body_c['big'])

            # Occupy all four slots: the old A connection plus three C sessions.
            c_sessions = [new_conn,
                          open_session(self.socket_path, rev_c),
                          open_session(self.socket_path, rev_c)]
            self.assertEqual(len(c_sessions) + 1, 4)

            busy_conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            busy_conn.connect(str(self.socket_path))
            self.assertEqual(read_frame(busy_conn), {'error': 'busy'})
            self.assertEqual(busy_conn.recv(16), b'')
            busy_conn.close()

            # Enable D; a takeover while C is draining is refused.
            rev_d = publish(db, body_d)
            fill_bodies(db, body_d)
            self.assertEqual(self._independent().activate_runtime()[0], rev_d)
            with self.assertRaises(ReplicationRejected) as caught:
                service.reload()
            self.assertEqual(caught.exception.reason, 'runtime_service_draining')

            # C sessions continue to serve while the old A worker drains.
            for conn in c_sessions:
                send_request(conn, 'empty')
                frame = read_frame(conn)
                self.assertEqual(frame['revision'], list(rev_c))
                self.assertEqual(base64.b64decode(frame['body']),
                                 body_c['empty'])

            # Finish the old connection's second request ('empty') by sending
            # the remaining length byte and the name, then half-close the
            # sender.  The request is now complete and must be answered.
            old.sendall(len('empty').to_bytes(2, 'big')[1:])
            old.sendall(b'empty')
            old.shutdown(socket.SHUT_WR)

            # Ordered results with no duplicate response: the full A 256 KiB
            # body, then the A empty body, then EOF.
            first = read_frame(old)
            self.assertEqual(first['revision'], list(rev_a))
            self.assertEqual(base64.b64decode(first['body']), body_a)
            second = read_frame(old)
            self.assertEqual(second['revision'], list(rev_a))
            self.assertEqual(base64.b64decode(second['body']), empty_a)
            self.assertEqual(old.recv(16), b'')
            old.close()

            self.assertTrue(service.wait_drained(10))

            # Three C sessions remain; promote D into the released capacity.
            self.assertEqual(service.reload(), rev_d)
            d_conn = open_session(self.socket_path, rev_d)
            send_request(d_conn, 'big')
            frame = read_frame(d_conn)
            self.assertEqual(frame['revision'], list(rev_d))
            self.assertEqual(base64.b64decode(frame['body']), body_d['big'])

            # A still-open C session remains pinned to C.
            pinned = c_sessions[1]
            send_request(pinned, 'big')
            frame = read_frame(pinned)
            self.assertEqual(frame['revision'], list(rev_c))
            self.assertEqual(base64.b64decode(frame['body']), body_c['big'])

            for conn in c_sessions:
                conn.close()
            d_conn.close()

        # The service removed only the socket it created; the library reopens
        # the enabled D configuration straight from the database.
        self.assertFalse(self.socket_path.exists())
        with self._independent().open_runtime() as (rev, read):
            self.assertEqual(rev, rev_d)
            self.assertEqual(read('big'), body_d['big'])

    # ------------------------------------------------------ protocol details

    def test_bad_request_ends_session_after_prior_responses(self):
        rev_a = publish(self.db, {'one': b'x', 'two': b'yy'})
        fill_bodies(self.db, {'one': b'x', 'two': b'yy'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            sock = open_session(self.socket_path, rev_a)
            send_request(sock, 'one')
            self.assertEqual(base64.b64decode(read_frame(sock)['body']), b'x')
            sock.sendall((129).to_bytes(2, 'big'))      # length out of range
            self.assertEqual(read_frame(sock), {'error': 'bad_request'})
            self.assertEqual(sock.recv(16), b'')
            sock.close()
            self.assertTrue(service.wait_drained(10))

    def test_illegal_utf8_name_is_bad_request(self):
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path):
            sock = open_session(self.socket_path, rev_a)
            sock.sendall((2).to_bytes(2, 'big') + b'\xff\xfe')
            self.assertEqual(read_frame(sock), {'error': 'bad_request'})
            self.assertEqual(sock.recv(16), b'')
            sock.close()

    def test_malformed_hello_is_bad_request(self):
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path):
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.connect(str(self.socket_path))
            # A JSON document that is not the required revision object.
            raw = b'[1, 2, 3]'
            sock.sendall(len(raw).to_bytes(4, 'big') + raw)
            self.assertEqual(read_frame(sock), {'error': 'bad_request'})
            self.assertEqual(sock.recv(16), b'')
            sock.close()

    def test_session_is_pinned_to_admission_revision(self):
        # The hello revision is informational: the worker always answers with
        # the revision it pinned at startup, even if the hello disagrees.
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            sock = open_session(self.socket_path, (999, 'other'))
            send_request(sock, 'one')
            frame = read_frame(sock)
            self.assertEqual(frame['revision'], list(rev_a))
            self.assertEqual(base64.b64decode(frame['body']), b'x')
            sock.close()
            self.assertTrue(service.wait_drained(10))

    def test_hello_split_byte_by_byte_is_reassembled(self):
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.connect(str(self.socket_path))
            hello = json.dumps({'revision': list(rev_a)}).encode('utf-8')
            framed = len(hello).to_bytes(4, 'big') + hello
            for byte in framed:               # deliver the hello one byte each
                sock.sendall(bytes([byte]))
            send_request(sock, 'one')
            self.assertEqual(base64.b64decode(read_frame(sock)['body']), b'x')
            sock.close()
            self.assertTrue(service.wait_drained(10))

    def test_reload_while_candidate_prepares_is_refused_as_draining(self):
        import threading
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        rev_b_body = self._body(0x62)
        rev_b = publish(self.db, {'one': rev_b_body})
        fill_bodies(self.db, {'one': rev_b_body})

        entered = threading.Event()
        release = threading.Event()
        outcomes = []

        def callback(pid, revision):
            entered.set()
            self.assertTrue(release.wait(10))

        def first_reload():
            try:
                outcomes.append(('ok', service.reload(before_promote=callback)))
            except ReplicationRejected as exc:
                outcomes.append(('reject', exc.reason))

        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            thread = threading.Thread(target=first_reload)
            thread.start()
            self.assertTrue(entered.wait(10))
            # A candidate is preparing and the old worker is still active:
            # at most two processes, and a serial reload cannot start a third.
            self.assertEqual(len(service._workers), 2)
            with self.assertRaises(ReplicationRejected) as caught:
                service.reload()
            self.assertEqual(caught.exception.reason, 'runtime_service_draining')
            release.set()
            thread.join(10)
            self.assertFalse(thread.is_alive())
            self.assertEqual(outcomes[0][0], 'ok')
            self.assertTrue(service.wait_drained(10))

    def test_half_closed_trailing_fragment_is_discarded(self):
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            sock = open_session(self.socket_path, rev_a)
            send_request(sock, 'one')
            sock.sendall(b'\x00')                     # one byte of a length
            sock.shutdown(socket.SHUT_WR)
            self.assertEqual(base64.b64decode(read_frame(sock)['body']), b'x')
            self.assertEqual(sock.recv(16), b'')
            sock.close()
            self.assertTrue(service.wait_drained(10))

    def test_missing_name_null_and_zero_byte_body_empty_string(self):
        rev_a = publish(self.db, {'zero': b''})
        fill_bodies(self.db, {'zero': b''})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            sock = open_session(self.socket_path, rev_a)
            send_request(sock, 'zero')
            send_request(sock, 'absent')
            self.assertEqual(base64.b64decode(read_frame(sock)['body']), b'')
            self.assertIsNone(read_frame(sock)['body'])
            sock.close()
            self.assertTrue(service.wait_drained(10))

    def test_pipelined_and_split_sends_preserve_order(self):
        bodies = {'n1': b'1', 'n2': b'22', 'n3': b'333'}
        rev_a = publish(self.db, bodies)
        fill_bodies(self.db, bodies)
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            sock = open_session(self.socket_path, rev_a)
            blob = b''.join(
                len(name.encode()).to_bytes(2, 'big') + name.encode()
                for name in ('n1', 'n2', 'n3', 'n1'))
            for byte in blob:                        # one byte at a time
                sock.sendall(bytes([byte]))
            got = [base64.b64decode(read_frame(sock)['body'])
                   for _ in range(4)]
            self.assertEqual(got, [b'1', b'22', b'333', b'1'])
            sock.close()
            self.assertTrue(service.wait_drained(10))

    def test_callback_exception_propagates_and_service_keeps_serving(self):
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            def boom(pid, revision):
                raise RuntimeError('callback failure')
            with self.assertRaises(RuntimeError):
                service.reload(before_promote=boom)
            sock = open_session(self.socket_path, rev_a)
            send_request(sock, 'one')
            self.assertEqual(base64.b64decode(read_frame(sock)['body']), b'x')
            sock.close()
            self.assertTrue(service.wait_drained(10))

    def test_reload_same_revision_returns_revision_and_rotates_worker(self):
        rev_a = publish(self.db, {'one': b'x'})
        fill_bodies(self.db, {'one': b'x'})
        self.db.activate_runtime()
        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path) as service:
            # No old worker is draining yet: wait_drained reports immediately.
            self.assertTrue(service.wait_drained(0))
            before = service._active
            self.assertEqual(service.reload(), rev_a)
            self.assertIsNot(service._active, before)
            self.assertTrue(service.wait_drained(10))

    def test_stalled_client_does_not_block_others_rejects_or_takeover(self):
        # One client stops reading a large body; every other activity must
        # continue on the same selector without timing out or stalling.
        big = self._body(0x7f)
        rev_a = publish(self.db, {'big': big, 'small': b's'})
        fill_bodies(self.db, {'big': big, 'small': b's'})
        self.db.activate_runtime()
        rev_b_body = self._body(0x6e)
        rev_b = publish(self.db, {'big': rev_b_body, 'small': b't'})
        fill_bodies(self.db, {'big': rev_b_body, 'small': b't'})
        # Leave B published and prepared but not enabled until after the
        # takeover, so the second session opened before reload is pinned to A.

        with RuntimeService(self.db_path, 'standby', members=MEMBERS,
                            socket_path=self.socket_path,
                            send_buffer=SOCKET_BUFFER) as service:
            stalled = open_session(self.socket_path, rev_a)
            send_request(stalled, 'big')
            self.assertTrue(wait_until(lambda: readable(stalled)))
            # Deliberately never read from ``stalled``.

            # A second, well-behaved session is served promptly and pinned to A.
            other = open_session(self.socket_path, rev_a)
            send_request(other, 'small')
            self.assertEqual(base64.b64decode(read_frame(other)['body']), b's')

            # Enable B, then take over while the stalled client holds a slot.
            self.assertEqual(self._independent().activate_runtime()[0], rev_b)
            self.assertEqual(service.reload(), rev_b)
            new = open_session(self.socket_path, rev_b)
            send_request(new, 'small')
            self.assertEqual(base64.b64decode(read_frame(new)['body']), b't')

            # Fill the remaining slots (stalled + other + new = 3), then the
            # next connection is rejected with busy.
            fourth = open_session(self.socket_path, rev_b)
            busy = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            busy.connect(str(self.socket_path))
            self.assertEqual(read_frame(busy), {'error': 'busy'})
            busy.close()

            # The stalled client still has its original A response waiting.
            self.assertTrue(readable(stalled))
            other.close()
            new.close()
            fourth.close()
            stalled.close()
            self.assertTrue(service.wait_drained(10))


if __name__ == '__main__':
    unittest.main()
