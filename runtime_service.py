"""Hot-reloading runtime configuration service on a fixed Unix socket.

The parent process keeps one listening socket for the whole lifetime of the
service and owns every accepted client socket in a single selector loop.
Worker subprocesses each pin one enabled runtime revision through
``Replica.open_runtime()``; the parent hands accepted client file descriptors
to the worker chosen at session admission with ``SCM_RIGHTS`` so the worker
processes the framed protocol while backpressure stays visible on the
parent's selector.  A promotion only changes routing: sessions admitted
before the hand-off keep their original worker until they finish.
"""
import base64
import contextlib
import errno
import json
import os
import select
import selectors
import socket
import struct
import subprocess
import sys
import threading
import time

# Workers are launched with ``-I`` (isolated mode), which removes the script
# directory from ``sys.path``; make the sibling ``replica`` module importable
# regardless of how the interpreter was started.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from replica import Replica, ReplicationRejected

READY_TIMEOUT = 5.0
MAX_SESSIONS = 4
MAX_NAME_BYTES = 128
MAX_HELLO_BYTES = 65536
MAX_PENDING_REQUESTS = 16
_RCV_BUFSIZE = 65536
_CONTROL_FDS = socket.CMSG_SPACE(struct.calcsize('i'))


def _frame_json(payload):
    raw = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    return len(raw).to_bytes(4, 'big') + raw


def _busy_frame():
    return _frame_json({'error': 'busy'})


def _bad_request_frame():
    return _frame_json({'error': 'bad_request'})


def _send_fds(sock, payload, fds):
    """Send one length-prefixed JSON control message, optionally with fds."""
    framed = len(payload).to_bytes(4, 'big') + payload
    view = memoryview(framed)
    sent = 0
    while sent < len(framed):
        ancillary = []
        if fds and sent == 0:
            ancillary = [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                          struct.pack('i' * len(fds), *fds))]
        try:
            count = sock.sendmsg([view[sent:]], ancillary)
        except BlockingIOError:
            select.select((), (sock,), ())
            continue
        if count == 0:
            raise OSError(errno.EPIPE, 'control socket closed')
        sent += count


class _ControlReader:
    """Length-prefixed JSON reader over a ``SOCK_STREAM`` control socket.

    Ancillary file descriptors may ride along with any chunk of a frame; they
    are accumulated and delivered with the completed message.  ``next_message``
    returns ``(payload, fds)``, ``None`` on peer EOF/error, or ``False`` when a
    non-blocking socket has no complete message yet.
    """

    def __init__(self, sock):
        self.sock = sock
        self._buf = bytearray()
        self._fds = []
        self._length = None

    def _pull(self, blocking):
        flags = 0 if blocking else socket.MSG_DONTWAIT
        try:
            chunks, ancillary, _flags, _addr = self.sock.recvmsg(
                65536, _CONTROL_FDS, flags)
        except BlockingIOError:
            return False
        except OSError:
            return None
        if not chunks:
            return None
        self._buf.extend(chunks)
        width = struct.calcsize('i')
        for _level, _type, data in ancillary:
            for offset in range(0, len(data), width):
                self._fds.append(
                    struct.unpack('i', data[offset:offset + width])[0])
        return True

    def next_message(self, *, blocking):
        while True:
            if self._length is None:
                if len(self._buf) >= 4:
                    self._length = int.from_bytes(self._buf[:4], 'big')
                    del self._buf[:4]
                else:
                    got = self._pull(blocking)
                    if got is not True:
                        return got
                    continue
            if len(self._buf) >= self._length:
                payload = bytes(self._buf[:self._length])
                del self._buf[:self._length]
                fds = self._fds
                self._fds = []
                self._length = None
                return payload, fds
            got = self._pull(blocking)
            if got is not True:
                return got


class _Worker:
    """Parent-side bookkeeping for one worker subprocess."""

    def __init__(self, proc, control, revision):
        self.proc = proc
        self.control = control
        self.reader = _ControlReader(control)
        self.revision = revision
        self.sessions = set()          # routed session ids, not file descriptors
        self.draining = False
        self.dead = False


class _SocketOutbox:
    """A non-blocking socket's queued outbound bytes."""

    def __init__(self):
        self.queue = bytearray()

    def feed(self, data):
        self.queue.extend(data)

    def flush(self, sock):
        """Write as much as possible.  Returns True when fully drained."""
        sent = 0
        total = len(self.queue)
        try:
            while sent < total:
                try:
                    count = sock.send(bytes(self.queue[sent:]))
                except BlockingIOError:
                    break
                except OSError:
                    # The peer is gone; treat the bytes as drained so callers
                    # close the socket instead of retrying forever.
                    self.queue.clear()
                    return True
                if count == 0:
                    break
                sent += count
        finally:
            # Slicing above creates no lingering export; a memoryview held
            # across the loop would forbid resizing this bytearray.
            del self.queue[:sent]
        return not self.queue

    @property
    def pending(self):
        return bool(self.queue)


class _ServiceCommand:
    def __init__(self, name, future, **payload):
        self.name = name
        self.future = future
        self.payload = payload


class _Future:
    def __init__(self):
        self._event = threading.Event()
        self._result = None

    def set_result(self, result):
        self._result = result
        self._event.set()

    def wait(self):
        self._event.wait()
        return self._result


class RuntimeService:
    """Serve pinned runtime revisions over one stable ``AF_UNIX`` socket."""

    def __init__(self, db_path, node, *, members, socket_path, send_buffer=16384):
        if not isinstance(send_buffer, int) or not 4096 <= send_buffer <= 65536:
            raise ValueError('send_buffer must be between 4096 and 65536 bytes')
        socket_path = os.fspath(socket_path)
        if os.path.exists(socket_path):
            # The caller owns the directory; an occupied path is never removed.
            raise OSError(errno.EADDRINUSE, 'runtime socket path already exists',
                          socket_path)
        self.db_path = os.fspath(db_path)
        self.node = node
        self.members = tuple(members)
        self.socket_path = socket_path
        self.send_buffer = send_buffer

        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._commands = []
        self._wake_r, self._wake_w = os.pipe()
        os.set_blocking(self._wake_r, False)

        self._thread = None
        self._selector = None
        self._listener = None
        self._active = None             # worker receiving new sessions
        self._draining = None           # worker serving only old sessions
        self._candidate = None
        self._workers = []
        self._busy = {}                 # fd -> (socket, outbox), parent-owned rejects
        self._session_count = 0
        self._next_session_id = 1
        self._closed = False

    # ------------------------------------------------------------ lifecycle

    def __enter__(self):
        try:
            self._start()
        except BaseException:
            self._cleanup_resources()
            raise
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def _start(self):
        self._open_listener()
        # The first worker pins the revision currently enabled in the db.
        worker, error = self._spawn_worker()
        if error is not None:
            with contextlib.suppress(OSError):
                self._listener.close()
            self._listener = None
            # The listener created this socket path; remove it on failed start.
            with contextlib.suppress(OSError):
                os.unlink(self.socket_path)
            if error == 'unready':
                raise ReplicationRejected('runtime_service_unready')
            raise ReplicationRejected('runtime_worker_failed')
        self._active = worker
        self._workers.append(worker)
        self._selector = selectors.DefaultSelector()
        self._selector.register(self._listener, selectors.EVENT_READ,
                                ('listen', None))
        self._selector.register(self._wake_r, selectors.EVENT_READ,
                                ('wake', None))
        self._selector.register(worker.control, selectors.EVENT_READ,
                                ('control', worker))
        self._thread = threading.Thread(target=self._run, name='runtime-service',
                                        daemon=True)
        self._thread.start()

    def _open_listener(self):
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.setblocking(False)
        created = False
        try:
            listener.bind(self.socket_path)
            created = True
            listener.listen(16)
            self._listener = listener
        except BaseException:
            with contextlib.suppress(OSError):
                listener.close()
            if created:
                with contextlib.suppress(OSError):
                    os.unlink(self.socket_path)
            raise

    def close(self):
        """Stop accepting, close every client and reap every worker."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            future = self._submit_locked('close')
        future.wait()
        self._cleanup_resources()

    def _cleanup_resources(self):
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=10)
            self._thread = None
        if self._selector is not None:
            with contextlib.suppress(Exception):
                self._selector.close()
            self._selector = None
        for fd in (self._wake_r, self._wake_w):
            with contextlib.suppress(OSError):
                os.close(fd)
        self._wake_r = self._wake_w = -1
        with contextlib.suppress(OSError):
            os.unlink(self.socket_path)

    # ------------------------------------------------------------ controls

    def reload(self, *, before_promote=None):
        """Start a candidate worker and atomically promote it when consistent."""
        if before_promote is not None and not callable(before_promote):
            raise TypeError('before_promote must be callable')
        with self._lock:
            if self._closed:
                raise RuntimeError('runtime service is closed')
            spawn_future = self._submit_locked('spawn_candidate')
        candidate = spawn_future.wait()
        if isinstance(candidate, BaseException):
            raise candidate

        # The callback runs in the operator thread: the service loop keeps
        # accepting sessions onto the old worker while it runs, and its
        # duration is therefore excluded from the readiness deadline.
        try:
            if before_promote is not None:
                before_promote(candidate.proc.pid, candidate.revision)
        except BaseException:
            self._abort_candidate(candidate)
            raise

        with self._lock:
            promote_future = self._submit_locked('promote_candidate',
                                                 candidate=candidate)
        result = promote_future.wait()
        if isinstance(result, BaseException):
            raise result
        return result

    def _abort_candidate(self, candidate):
        with self._lock:
            if self._closed:
                return
            future = self._submit_locked('discard_candidate', candidate=candidate)
        result = future.wait()
        if isinstance(result, BaseException):
            raise result

    def wait_drained(self, timeout):
        """Wait for the draining worker to finish and be reaped."""
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) \
                or timeout < 0:
            raise ValueError('timeout must be a non-negative number')
        deadline = time.monotonic() + float(timeout)
        while True:
            with self._cv:
                draining = self._draining is not None
            if not draining:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            with self._cv:
                self._cv.wait(timeout=min(remaining, 0.05))

    def _submit_locked(self, name, **payload):
        future = _Future()
        self._commands.append(_ServiceCommand(name, future, **payload))
        try:
            os.write(self._wake_w, b'x')
        except OSError:
            pass
        return future

    # -------------------------------------------------------- worker spawn

    def _spawn_worker(self):
        """Spawn a worker and wait for its readiness report.

        Returns ``(worker, None)`` or ``(None, reason)`` where reason is
        ``'unready'`` (no enabled configuration) or ``'failed'``.
        """
        parent_sock, child_sock = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        proc = None
        child_sock_open = True
        try:
            parent_sock.setblocking(True)
            child_fd = child_sock.fileno()
            proc = subprocess.Popen(
                [sys.executable, '-I', '-B',
                 os.path.abspath(__file__),
                 self.db_path, self.node, self.members[0], self.members[1],
                 str(child_fd)],
                pass_fds=(child_fd,),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True)
            child_sock.close()
            child_sock_open = False
            worker_sock = parent_sock
            worker_sock.settimeout(READY_TIMEOUT)
            reader = _ControlReader(worker_sock)
            message = reader.next_message(blocking=True)
            if not message:
                self._reap_proc(proc)
                with contextlib.suppress(OSError):
                    worker_sock.close()
                return None, 'failed'
            payload, fds = message
            for passed in fds:
                with contextlib.suppress(OSError):
                    os.close(passed)
            payload = json.loads(payload.decode('utf-8'))
            if payload.get('status') != 'ready':
                self._reap_proc(proc)
                with contextlib.suppress(OSError):
                    worker_sock.close()
                if payload.get('reason') == 'runtime_service_unready':
                    return None, 'unready'
                return None, 'failed'
            revision = tuple(payload['revision'])
            worker_sock.setblocking(False)
            return _Worker(proc, worker_sock, revision), None
        except BaseException:
            with contextlib.suppress(OSError):
                parent_sock.close()
            if child_sock_open:
                with contextlib.suppress(OSError):
                    child_sock.close()
            if proc is not None:
                self._reap_proc(proc)
            return None, 'failed'

    @staticmethod
    def _reap_proc(proc):
        if proc.poll() is None:
            with contextlib.suppress(OSError):
                proc.terminate()
            try:
                proc.wait(timeout=2)
            except Exception:
                with contextlib.suppress(OSError):
                    proc.kill()
                with contextlib.suppress(Exception):
                    proc.wait(timeout=2)
        else:
            proc.wait()

    # ------------------------------------------------------------- the loop

    def _run(self):
        selector = self._selector
        try:
            while True:
                for key, events in selector.select(timeout=0.5):
                    tag, worker = key.data
                    if tag == 'wake':
                        self._drain_wake()
                        self._process_commands()
                    elif tag == 'listen':
                        self._accept_pending()
                    elif tag == 'control':
                        self._handle_control(worker)
                    elif tag == 'busy':
                        self._handle_busy(key)
                self._process_commands()
                with self._lock:
                    closed = self._closed
                if closed and not self._session_count and not self._workers \
                        and not self._busy:
                    break
        except BaseException:
            # Never leave operator threads waiting on a dead loop thread.
            with self._lock:
                pending = list(self._commands)
                self._commands.clear()
            for command in pending:
                command.future.set_result(
                    RuntimeError('runtime service loop failed'))
            raise

    def _drain_wake(self):
        try:
            while os.read(self._wake_r, 256):
                pass
        except BlockingIOError:
            pass
        except OSError:
            pass

    def _process_commands(self):
        while True:
            with self._lock:
                if not self._commands:
                    return
                command = self._commands.pop(0)
            handler = getattr(self, '_cmd_' + command.name)
            try:
                result = handler(command)
            except BaseException as exc:  # surface to the caller thread
                command.future.set_result(exc)
            else:
                command.future.set_result(result)

    def _cmd_spawn_candidate(self, command):
        # An old worker still draining means a third process is forbidden.
        if self._draining is not None or self._candidate is not None:
            raise ReplicationRejected('runtime_service_draining')
        worker, error = self._spawn_worker()
        if error is not None:
            raise ReplicationRejected('runtime_worker_failed')
        self._candidate = worker
        self._workers.append(worker)
        self._selector.register(worker.control, selectors.EVENT_READ,
                                ('control', worker))
        return worker

    def _cmd_discard_candidate(self, command):
        worker = command.payload['candidate']
        if worker is self._candidate:
            self._discard_candidate(worker)
        return True

    def _cmd_promote_candidate(self, command):
        worker = command.payload['candidate']
        if worker is not self._candidate:
            # A concurrently observed worker death already discarded it.
            raise ReplicationRejected('runtime_worker_failed')
        # Common hand-off point: liveness and the enabled-revision check happen
        # together with the routing switch, under no other loop mutation.
        if worker.proc.poll() is not None:
            self._discard_candidate(worker)
            raise ReplicationRejected('runtime_worker_failed')
        enabled = self._read_enabled_revision()
        if enabled != worker.revision:
            self._discard_candidate(worker)
            raise ReplicationRejected('runtime_service_changed')
        previous = self._active
        self._active = worker
        self._candidate = None
        if previous is not None and previous is not worker:
            previous.draining = True
            with self._cv:
                self._draining = previous
                self._cv.notify_all()
            with contextlib.suppress(OSError):
                _send_fds(previous.control,
                          json.dumps({'command': 'drain'}).encode('utf-8'), ())
        return worker.revision

    def _discard_candidate(self, worker):
        self._candidate = None
        if worker in self._workers:
            self._workers.remove(worker)
        with contextlib.suppress(Exception):
            self._selector.unregister(worker.control)
        self._shutdown_worker(worker)

    def _cmd_close(self, command):
        # Stop accepting new connections immediately.
        with contextlib.suppress(Exception):
            self._selector.unregister(self._listener)
        with contextlib.suppress(OSError):
            self._listener.close()
        # Routed client fds live in the worker processes; terminating them
        # below closes every client.  Finish or abandon in-flight busy rejects.
        for fd in tuple(self._busy):
            self._close_busy(fd)
        # All workers are asked to stop, then reaped.
        for worker in tuple(self._workers):
            self._shutdown_worker(worker)
        self._workers.clear()
        self._active = None
        with self._cv:
            self._draining = None
            self._candidate = None
            self._cv.notify_all()
        return True

    def _shutdown_worker(self, worker):
        if worker.dead:
            return
        worker.dead = True
        with contextlib.suppress(Exception):
            self._selector.unregister(worker.control)
        with contextlib.suppress(OSError):
            _send_fds(worker.control,
                      json.dumps({'command': 'shutdown'}).encode('utf-8'), ())
        with contextlib.suppress(OSError):
            worker.control.close()
        self._reap_proc(worker.proc)
        self._session_count -= len(worker.sessions)
        worker.sessions.clear()

    # ------------------------------------------------------------- accept

    def _accept_pending(self):
        while True:
            try:
                client, _addr = self._listener.accept()
            except BlockingIOError:
                return
            except OSError:
                return
            client.setblocking(False)
            with contextlib.suppress(OSError):
                client.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF,
                                  self.send_buffer)
            if self._session_count >= MAX_SESSIONS or self._active is None:
                self._reject_busy(client)
                continue
            self._route_client(client)

    def _reject_busy(self, client):
        outbox = _SocketOutbox()
        outbox.feed(_busy_frame())
        fd = client.fileno()
        self._busy[fd] = (client, outbox)
        self._selector.register(client, selectors.EVENT_WRITE, ('busy', None))
        if outbox.flush(client):
            self._close_busy(fd)

    def _handle_busy(self, key):
        fd = key.fd
        item = self._busy.get(fd)
        if item is None:
            return
        client, outbox = item
        if outbox.flush(client):
            self._close_busy(fd)

    def _close_busy(self, fd):
        item = self._busy.pop(fd, None)
        if item is None:
            return
        client, _outbox = item
        with contextlib.suppress(Exception):
            self._selector.unregister(client)
        with contextlib.suppress(OSError):
            client.close()

    def _route_client(self, client):
        worker = self._active
        session_id = self._next_session_id
        self._next_session_id += 1
        fd = client.fileno()
        try:
            _send_fds(worker.control,
                      json.dumps({'command': 'session', 'session_id': session_id,
                                  'send_buffer': self.send_buffer}).encode('utf-8'),
                      (fd,))
        except OSError:
            client.close()
            return
        # The worker receives a duplicate of the fd and fully owns the client
        # (protocol, EOF/hang-up and backpressure).  The parent closes its own
        # copy immediately and only keeps id-based capacity bookkeeping, so a
        # recycled file descriptor can never alias a later session.
        client.close()
        worker.sessions.add(session_id)
        self._session_count += 1

    def _release_session(self, session_id, worker):
        if session_id in worker.sessions:
            worker.sessions.discard(session_id)
            self._session_count -= 1
            self._maybe_finish_draining(worker)

    def _maybe_finish_draining(self, worker):
        if worker is self._draining and not worker.sessions:
            with self._cv:
                self._draining = None
                self._cv.notify_all()
            if worker in self._workers:
                self._workers.remove(worker)
            self._shutdown_worker(worker)

    # ------------------------------------------------------- worker reports

    def _handle_control(self, worker):
        while True:
            message = worker.reader.next_message(blocking=False)
            if message is False:
                return
            if message is None:
                self._worker_gone(worker)
                return
            payload, fds = message
            for passed in fds:
                with contextlib.suppress(OSError):
                    os.close(passed)
            try:
                notice = json.loads(payload.decode('utf-8'))
            except ValueError:
                continue
            if notice.get('event') == 'session_closed':
                self._release_session(int(notice['session_id']), worker)

    def _worker_gone(self, worker):
        worker.dead = True
        with contextlib.suppress(Exception):
            self._selector.unregister(worker.control)
        with contextlib.suppress(OSError):
            worker.control.close()
        self._reap_proc(worker.proc)
        # Every session routed to a dead worker ends with it.
        self._session_count -= len(worker.sessions)
        worker.sessions.clear()
        if worker in self._workers:
            self._workers.remove(worker)
        if worker is self._candidate:
            self._candidate = None
        if worker is self._draining:
            with self._cv:
                self._draining = None
                self._cv.notify_all()
        if worker is self._active:
            # No transparent retry is promised: surviving sessions are dropped
            # and new connections get busy errors until a reload promotes one.
            self._active = None
            survivor = next((w for w in self._workers if not w.draining), None)
            if survivor is not None:
                self._active = survivor

    def _read_enabled_revision(self):
        replica = Replica(self.db_path, self.node, members=self.members)
        with replica.open_runtime() as (revision, _read):
            return revision


# =====================================================================
# Worker process
# =====================================================================


class _Session:
    HELLO = 0
    READY = 1

    def __init__(self, sock, revision, read, session_id):
        self.sock = sock
        self.session_id = session_id
        self.revision = revision
        self.read = read
        self.phase = self.HELLO
        self.buffer = bytearray()
        self.hello_needed = 4
        self.name_needed = 0
        self.outbox = _SocketOutbox()
        self.closing = False
        self.pending = 0

    def queue(self, data):
        self.outbox.feed(data)


def _valid_hello(hello):
    if not isinstance(hello, dict):
        return False
    revision = hello.get('revision')
    if not isinstance(revision, list) or len(revision) != 2:
        return False
    tick, node = revision
    if type(tick) is not int or not isinstance(node, str) or not node:
        return False
    return True


def _worker_main(db_path, node, members, control_fd):
    control = socket.socket(fileno=control_fd)
    control.setblocking(False)
    control_reader = _ControlReader(control)
    selector = selectors.DefaultSelector()
    selector.register(control, selectors.EVENT_READ, ('control', None))

    replica = Replica(db_path, node, members=members)
    try:
        runtime = replica.open_runtime()
        revision, read = runtime.__enter__()
    except ReplicationRejected as exc:
        _send_fds(control, json.dumps(
            {'status': 'failed', 'reason': exc.reason}).encode('utf-8'), ())
        control.close()
        selector.close()
        return
    if revision is None:
        _send_fds(control, json.dumps(
            {'status': 'failed',
             'reason': 'runtime_service_unready'}).encode('utf-8'), ())
        control.close()
        selector.close()
        return

    _send_fds(control, json.dumps(
        {'status': 'ready', 'revision': list(revision)}).encode('utf-8'), ())

    sessions = {}          # session id -> _Session
    shutdown = False
    draining = False

    def close_session(session):
        session_id = session.session_id
        with contextlib.suppress(Exception):
            selector.unregister(session.sock)
        with contextlib.suppress(OSError):
            session.sock.close()
        sessions.pop(session_id, None)
        with contextlib.suppress(OSError):
            _send_fds(control, json.dumps(
                {'event': 'session_closed',
                 'session_id': session_id}).encode('utf-8'), ())

    def should_exit():
        # A draining worker with no remaining sessions has no work left and
        # exits on its own; the parent then reaps it and releases the slot.
        return draining and not sessions

    def send_response(session, name):
        body = session.read(name)
        if body is None:
            payload = {'revision': list(session.revision), 'body': None}
        else:
            payload = {'revision': list(session.revision),
                       'body': base64.b64encode(body).decode('ascii')}
        session.queue(_frame_json(payload))

    def fail_session(session):
        session.queue(_bad_request_frame())
        session.closing = True

    def process_bytes(session):
        """Parse everything buffered and queue ordered responses/errors."""
        while True:
            if session.phase == _Session.HELLO:
                if len(session.buffer) < session.hello_needed:
                    return
                if session.hello_needed == 4:
                    hello_length = int.from_bytes(
                        bytes(session.buffer[:4]), 'big')
                    if not 1 <= hello_length <= MAX_HELLO_BYTES:
                        fail_session(session)
                        return
                    session.hello_needed = 4 + hello_length
                    if len(session.buffer) < session.hello_needed:
                        return
                raw = bytes(session.buffer[4:session.hello_needed])
                del session.buffer[:session.hello_needed]
                try:
                    hello = json.loads(raw.decode('utf-8'))
                except (ValueError, UnicodeDecodeError):
                    fail_session(session)
                    return
                if not _valid_hello(hello):
                    fail_session(session)
                    return
                session.phase = _Session.READY
                session.hello_needed = 0

            # Request framing: 2-byte length then that many UTF-8 name bytes.
            if session.name_needed == 0:
                if len(session.buffer) < 2:
                    return
                name_length = int.from_bytes(bytes(session.buffer[:2]), 'big')
                if not 1 <= name_length <= MAX_NAME_BYTES:
                    fail_session(session)
                    return
                session.name_needed = name_length
            if len(session.buffer) < 2 + session.name_needed:
                return
            try:
                name = bytes(
                    session.buffer[2:2 + session.name_needed]).decode('utf-8')
            except UnicodeDecodeError:
                fail_session(session)
                return
            del session.buffer[:2 + session.name_needed]
            session.name_needed = 0
            session.pending += 1
            send_response(session, name)
            if session.pending >= MAX_PENDING_REQUESTS:
                # Bound memory: stop reading until queued responses drain.
                refresh_interest(session)
                return

    def readable(session):
        try:
            chunk = session.sock.recv(_RCV_BUFSIZE)
        except BlockingIOError:
            return
        except OSError:
            close_session(session)
            return
        if chunk:
            session.buffer.extend(chunk)
            process_bytes(session)
            if session.sock.fileno() == -1:
                return
            refresh_interest(session)
        else:
            # Sender half-closed: a trailing fragment is discarded.  Complete
            # requests already queued their responses in order.
            session.closing = True
            refresh_interest(session)

    def writable(session):
        if session.outbox.flush(session.sock):
            # Every queued response has now been sent.
            session.pending = 0
            if session.closing:
                close_session(session)
                return
            refresh_interest(session)
        else:
            with contextlib.suppress(Exception):
                selector.modify(session.sock, selectors.EVENT_WRITE,
                                ('session', session))

    def refresh_interest(session):
        events = 0
        if not session.closing and session.pending < MAX_PENDING_REQUESTS:
            events |= selectors.EVENT_READ
        if session.outbox.pending:
            events |= selectors.EVENT_WRITE
        if events == 0:
            close_session(session)
            return
        with contextlib.suppress(Exception):
            selector.modify(session.sock, events, ('session', session))

    def accept_session(session_id, fd, send_buffer):
        sock = socket.socket(fileno=fd)
        sock.setblocking(False)
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, send_buffer)
        session = _Session(sock, revision, read, session_id)
        sessions[session_id] = session
        selector.register(sock, selectors.EVENT_READ, ('session', session))

    def handle_control():
        nonlocal shutdown, draining
        while True:
            message = control_reader.next_message(blocking=False)
            if message is False:
                return
            if message is None:
                shutdown = True
                return
            payload, fds = message
            try:
                command = json.loads(payload.decode('utf-8'))
            except ValueError:
                for fd in fds:
                    with contextlib.suppress(OSError):
                        os.close(fd)
                continue
            if command.get('command') == 'session':
                if fds:
                    accept_session(int(command.get('session_id', 0)), fds[0],
                                   int(command.get('send_buffer', 16384)))
                for extra in fds[1:]:
                    with contextlib.suppress(OSError):
                        os.close(extra)
            elif command.get('command') in ('drain', 'shutdown'):
                if command.get('command') == 'shutdown':
                    shutdown = True
                else:
                    draining = True
            else:
                for fd in fds:
                    with contextlib.suppress(OSError):
                        os.close(fd)

    while not shutdown:
        if should_exit():
            break
        events = selector.select(timeout=0.2)
        for key, event_flags in events:
            tag, session = key.data
            if tag == 'control':
                handle_control()
                if shutdown:
                    break
            elif tag == 'session':
                if event_flags & selectors.EVENT_READ:
                    readable(session)
                if session.sock.fileno() != -1 \
                        and event_flags & selectors.EVENT_WRITE:
                    writable(session)
        if should_exit():
            break

    for session in tuple(sessions.values()):
        with contextlib.suppress(Exception):
            selector.unregister(session.sock)
        with contextlib.suppress(OSError):
            session.sock.close()
    with contextlib.suppress(Exception):
        runtime.__exit__(None, None, None)
    with contextlib.suppress(OSError):
        control.close()
    selector.close()


def _worker_entry():
    db_path = sys.argv[1]
    node = sys.argv[2]
    members = (sys.argv[3], sys.argv[4])
    control_fd = int(sys.argv[5])
    _worker_main(db_path, node, members, control_fd)


if __name__ == '__main__':
    _worker_entry()
