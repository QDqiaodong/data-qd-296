"""Durable last-writer-wins replication with explicit deletion records."""
import hashlib
import os
import sqlite3
import tempfile
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional

try:  # Linux/POSIX; the rebuild-stream guard is advisory between processes.
    import fcntl
except ImportError:  # pragma: no cover - only relevant outside POSIX
    fcntl = None


MAX_RECORDS = 512
MAX_TEXT_BYTES = 128
MAX_VALUE_BYTES = 256 * 1024
TICK_LIMIT = 2 ** 63

RELEASE_CHECK_LIMIT = 16
RELEASE_WRITE_LIMIT = 16
RELEASE_NODE_LIMIT = 128
RELEASE_KEY_LIMIT = 512
RELEASE_BATCH_LIMIT = 128
RELEASE_READ_LIMIT = 16
_RELEASE_MAGIC = b'RL\x01'


@dataclass(frozen=True)
class Release:
    tick: int
    node: str
    checks: tuple
    writes: tuple

    @property
    def revision(self):
        return self.tick, self.node


class _PayloadReader:
    def __init__(self, data):
        self.data, self.pos = data, 0

    def take(self, size):
        end = self.pos + size
        if end > len(self.data):
            raise ValueError('truncated release payload')
        chunk = self.data[self.pos:end]
        self.pos = end
        return chunk

    def u16(self):
        return int.from_bytes(self.take(2), 'big')

    def u32(self):
        return int.from_bytes(self.take(4), 'big')

    def u64(self):
        return int.from_bytes(self.take(8), 'big')


def _encode_release(rel):
    """Canonical wire/storage encoding of one release candidate."""
    parts = [_RELEASE_MAGIC, len(rel.checks).to_bytes(2, 'big')]
    for key, expected in rel.checks:
        key_bytes = key.encode('utf-8')
        parts.append(len(key_bytes).to_bytes(2, 'big'))
        parts.append(key_bytes)
        if expected is None:
            parts.append(b'\x00')
        else:
            tick, node = expected
            node_bytes = node.encode('utf-8')
            parts.append(b'\x01')
            parts.append(tick.to_bytes(8, 'big'))
            parts.append(len(node_bytes).to_bytes(2, 'big'))
            parts.append(node_bytes)
    parts.append(len(rel.writes).to_bytes(2, 'big'))
    for key, value in rel.writes:
        key_bytes = key.encode('utf-8')
        parts.append(len(key_bytes).to_bytes(2, 'big'))
        parts.append(key_bytes)
        if value is None:
            parts.append(b'\x00')
        else:
            parts.append(b'\x01')
            parts.append(len(value).to_bytes(4, 'big'))
            parts.append(value)
    return b''.join(parts)


def _decode_release(payload, members):
    """Decode a payload and fully re-validate it.  Raises ValueError on malformed data."""
    if not isinstance(payload, (bytes, bytearray)):
        raise ValueError('release payload must be bytes')
    reader = _PayloadReader(bytes(payload))
    if reader.take(len(_RELEASE_MAGIC)) != _RELEASE_MAGIC:
        raise ValueError('bad release payload magic')
    checks = []
    check_count = reader.u16()
    if check_count > RELEASE_CHECK_LIMIT:
        raise ValueError('too many release checks')
    previous = None
    for _ in range(check_count):
        key = reader.take(reader.u16()).decode('utf-8')
        Replica._check_release_key(key)
        if previous is not None and key <= previous:
            raise ValueError('release checks must be sorted by unique key')
        previous = key
        flag = reader.take(1)
        if flag == b'\x00':
            expected = None
        elif flag == b'\x01':
            tick = reader.u64()
            if not 0 < tick < TICK_LIMIT:
                raise ValueError('invalid release tick')
            node = reader.take(reader.u16()).decode('utf-8')
            Replica._check_name(node)
            if node not in members:
                raise ValueError('release revision node is not a member')
            expected = (tick, node)
        else:
            raise ValueError('bad release check flag')
        checks.append((key, expected))
    writes = []
    write_count = reader.u16()
    if not 1 <= write_count <= RELEASE_WRITE_LIMIT:
        raise ValueError('release must carry between one and sixteen writes')
    previous = None
    for _ in range(write_count):
        key = reader.take(reader.u16()).decode('utf-8')
        Replica._check_release_key(key)
        if previous is not None and key <= previous:
            raise ValueError('release writes must be sorted by unique key')
        previous = key
        flag = reader.take(1)
        if flag == b'\x00':
            value = None
        elif flag == b'\x01':
            value = reader.take(reader.u32())
            if len(value) > MAX_VALUE_BYTES:
                raise ValueError('release value is too large')
        else:
            raise ValueError('bad release write flag')
        writes.append((key, value))
    if reader.pos != len(payload):
        raise ValueError('trailing bytes in release payload')
    return Release(0, '', tuple(checks), tuple(writes))


@dataclass(frozen=True)
class Record:
    key: str
    tick: int
    node: str
    value: Optional[bytes]

    @property
    def stamp(self):
        return self.tick, self.node


@dataclass(frozen=True)
class Frame:
    epoch: int
    source: str
    records: tuple


@dataclass(frozen=True)
class RepairEntry:
    key: str
    tick: int
    node: str
    size: Optional[int]
    digest: Optional[bytes]


@dataclass(frozen=True)
class RepairOffer:
    epoch: int
    source: str
    tick: int
    entries: tuple


@dataclass(frozen=True)
class RebuildHeader:
    epoch: int
    source: str
    target: str
    count: int
    tick: int


class ConflictingStamp(ValueError):
    pass


class ReplicationRejected(ValueError):
    def __init__(self, reason):
        self.reason = reason
        super().__init__(reason)


class _RepairRestart(Exception):
    """Internal: abandon an attempt because the target body changed mid-flight."""


class Replica:
    def __init__(self, path, node, *, members=None):
        self._text(node)
        self.path, self.node = path, node
        self._members = None
        self._role = None
        self._epoch = None
        if members is not None:
            self._members = self._validate_members(members, node)
            self._role = 'primary' if node == self._members[0] else 'standby'
        self._open(members is not None)

    # ------------------------------------------------------------------ setup

    @classmethod
    def _validate_members(cls, members, node):
        if not isinstance(members, (tuple, list)) or len(members) != 2:
            raise ValueError('members must be two ordered node names')
        primary, standby = members
        for name in (primary, standby):
            cls._check_name(name)
        if primary == standby:
            raise ValueError('members must be distinct')
        if node not in (primary, standby):
            raise ValueError('node must be one of members')
        return primary, standby

    @staticmethod
    def _check_name(name):
        if not isinstance(name, str) or not name:
            raise ValueError('expected nonempty string')
        if len(name.encode('utf-8')) > MAX_TEXT_BYTES:
            raise ValueError('node name is too long')

    def _open(self, managed_requested):
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            db.isolation_level = None
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            if 'managed' in tables:
                if not managed_requested:
                    raise ValueError('managed replica requires members')
                row = db.execute(
                    'SELECT primary_node,standby_node,epoch FROM managed WHERE id=1').fetchone()
                if row is None or (row[0], row[1]) != self._members:
                    raise ValueError('members differ from existing managed replica')
                if db.execute('SELECT node FROM replica').fetchone() != (self.node,):
                    raise ValueError('node identity differs from existing database')
                self._epoch = row[2]
                self._create_release_tables(db)
                self._ensure_wal(db)
                return

            db.execute('BEGIN IMMEDIATE')
            try:
                db.execute('CREATE TABLE IF NOT EXISTS replica '
                           '(id INTEGER PRIMARY KEY CHECK(id=1), node TEXT, tick INTEGER)')
                row = db.execute('SELECT node FROM replica WHERE id=1').fetchone()
                if row is None:
                    db.execute('INSERT INTO replica VALUES (1,?,0)', (self.node,))
                elif row != (self.node,):
                    raise ValueError('node identity differs from existing database')
                db.execute('CREATE TABLE IF NOT EXISTS records '
                           '(key TEXT PRIMARY KEY, tick INTEGER NOT NULL, '
                           'node TEXT NOT NULL, value BLOB)')
                if managed_requested:
                    self._validate_adoption(db)
                    db.execute('CREATE TABLE IF NOT EXISTS managed '
                               '(id INTEGER PRIMARY KEY CHECK(id=1), primary_node TEXT NOT NULL, '
                               'standby_node TEXT NOT NULL, epoch INTEGER NOT NULL)')
                    db.execute('INSERT INTO managed VALUES (1,?,?,1)', self._members)
                    self._epoch = 1
                    self._create_release_tables(db)
                db.execute('COMMIT')
            except BaseException:
                db.execute('ROLLBACK')
                raise
            if managed_requested:
                self._ensure_wal(db)

    def _validate_adoption(self, db):
        clock = db.execute('SELECT tick FROM replica WHERE id=1').fetchone()[0]
        if type(clock) is not int or not 0 <= clock < TICK_LIMIT:
            raise ValueError('clock is out of range')
        count = db.execute('SELECT COUNT(*) FROM records').fetchone()[0]
        if count > MAX_RECORDS:
            raise ValueError('too many records to adopt')
        for row in db.execute('SELECT key,tick,node,value FROM records'):
            self._validate_managed_record(Record(*row))

    @staticmethod
    def _ensure_wal(db):
        mode = db.execute('PRAGMA journal_mode').fetchone()[0]
        if str(mode).lower() != 'wal':
            db.execute('PRAGMA journal_mode=WAL')

    def _create_release_tables(self, db):
        db.execute('CREATE TABLE IF NOT EXISTS release_clock '
                   '(id INTEGER PRIMARY KEY CHECK(id=1), tick INTEGER NOT NULL)')
        db.execute('INSERT OR IGNORE INTO release_clock VALUES (1,0)')
        # Payloads live exactly once in release_candidates.  Staging membership
        # is tracked in the tiny release_staging table, so making a whole batch
        # visible only rewrites small pages and never the large payload pages.
        db.execute('CREATE TABLE IF NOT EXISTS release_candidates '
                   '(tick INTEGER NOT NULL, node TEXT NOT NULL, payload BLOB NOT NULL, '
                   'status TEXT NOT NULL CHECK(status IN (\'applied\',\'blocked\')), '
                   'PRIMARY KEY (tick, node))')
        db.execute('CREATE TABLE IF NOT EXISTS release_staging '
                   '(tick INTEGER NOT NULL, node TEXT NOT NULL, PRIMARY KEY (tick, node))')
        db.execute('CREATE TABLE IF NOT EXISTS release_current '
                   '(key TEXT PRIMARY KEY, tick INTEGER NOT NULL, node TEXT NOT NULL)')

    @staticmethod
    def _check_release_key(key):
        if not isinstance(key, str) or not key:
            raise ValueError('expected nonempty string')
        if len(key.encode('utf-8')) > MAX_TEXT_BYTES:
            raise ValueError('release key is too long')

    @classmethod
    def _check_revision(cls, revision, members):
        if not isinstance(revision, tuple) or len(revision) != 2:
            raise ValueError('expected a (tick, node) revision')
        tick, node = revision
        if type(tick) is not int or not 0 < tick < TICK_LIMIT:
            raise ValueError('invalid release tick')
        cls._check_name(node)
        if node not in members:
            raise ValueError('revision node is not a member')

    def _validate_release_shape(self, checks, writes, *, remote=False, stamp=None):
        if not isinstance(checks, tuple):
            raise ValueError('release checks must be a tuple')
        if not isinstance(writes, tuple):
            raise ValueError('release writes must be a tuple')
        if len(checks) > RELEASE_CHECK_LIMIT:
            raise ValueError('too many release checks')
        if not 1 <= len(writes) <= RELEASE_WRITE_LIMIT:
            raise ValueError('release must carry between one and sixteen writes')
        previous = None
        for item in checks:
            if not isinstance(item, tuple) or len(item) != 2:
                raise ValueError('each release check must be (key, expected_revision)')
            key, expected = item
            self._check_release_key(key)
            if previous is not None and key <= previous:
                raise ValueError('release checks must be sorted by unique key')
            previous = key
            if expected is not None:
                self._check_revision(expected, self._members)
        previous = None
        for item in writes:
            if not isinstance(item, tuple) or len(item) != 2:
                raise ValueError('each release write must be (key, value)')
            key, value = item
            self._check_release_key(key)
            if previous is not None and key <= previous:
                raise ValueError('release writes must be sorted by unique key')
            previous = key
            if value is not None:
                if not isinstance(value, bytes) or len(value) > MAX_VALUE_BYTES:
                    raise ValueError('release value must be bytes no larger than 256 KiB')
        if stamp is not None:
            tick, node = stamp
            if type(tick) is not int or not 0 < tick < TICK_LIMIT:
                raise ValueError('invalid release tick')
            if remote:
                if node != self._peer:
                    raise ReplicationRejected('wrong_peer')
            elif node not in self._members:
                raise ValueError('release node is not a member')

    @staticmethod
    def _text(item):
        if not isinstance(item, str) or not item:
            raise ValueError('expected nonempty string')

    @classmethod
    def _validate_managed_record(cls, record):
        if not isinstance(record, Record):
            raise ValueError('expected replica record')
        key, node = record.key, record.node
        for name in (key, node):
            if not isinstance(name, str) or not name:
                raise ValueError('expected nonempty string')
            if len(name.encode('utf-8')) > MAX_TEXT_BYTES:
                raise ValueError('name is too long')
        if type(record.tick) is not int or not 0 < record.tick < TICK_LIMIT:
            raise ValueError('invalid replica tick')
        if record.value is not None:
            if not isinstance(record.value, bytes) or len(record.value) > MAX_VALUE_BYTES:
                raise ValueError('invalid replica value')

    def _require_managed(self):
        if self._members is None:
            raise ValueError('managed replica required')

    def _require_role(self, role):
        self._require_managed()
        if self._role != role:
            raise ReplicationRejected('wrong_peer')

    @property
    def _peer(self):
        return self._members[1] if self._role == 'primary' else self._members[0]

    # ------------------------------------------------------------- local I/O

    @contextmanager
    def _connect(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _save(db, record):
        db.execute('INSERT INTO records VALUES (?,?,?,?) ON CONFLICT(key) DO UPDATE SET '
                   'tick=excluded.tick, node=excluded.node, value=excluded.value',
                   (record.key, record.tick, record.node, record.value))

    def _local(self, key, value):
        if self._members is not None:
            self._validate_managed_record(Record(key, 1, self.node, None))
        else:
            self._text(key)
        with self._connect(write=True) as db:
            tick = db.execute('SELECT tick FROM replica').fetchone()[0] + 1
            if tick >= TICK_LIMIT:
                raise ValueError('clock is out of range')
            if self._members is not None:
                if db.execute('SELECT 1 FROM records WHERE key=?', (key,)).fetchone() is None:
                    count = db.execute('SELECT COUNT(*) FROM records').fetchone()[0]
                    if count >= MAX_RECORDS:
                        raise ValueError('record limit exceeded')
                record = Record(key, tick, self.node, value)
                self._validate_managed_record(record)
            else:
                record = Record(key, tick, self.node, value)
            db.execute('UPDATE replica SET tick=? WHERE id=1', (tick,))
            self._save(db, record)
            return record

    def put(self, key, value):
        if not isinstance(value, bytes):
            raise ValueError('value must be bytes')
        if self._members is not None and len(value) > MAX_VALUE_BYTES:
            raise ValueError('value is too large')
        return self._local(key, value)

    def delete(self, key):
        return self._local(key, None)

    def get(self, key):
        with self._connect() as db:
            row = db.execute('SELECT value FROM records WHERE key=?', (key,)).fetchone()
            return row[0] if row else None

    def export(self):
        with self._connect() as db:
            return tuple(Record(*row) for row in
                         db.execute('SELECT key,tick,node,value FROM records ORDER BY key'))

    def merge(self, records):
        if self._members is not None:
            raise ReplicationRejected('frame_required')
        changed = 0
        seen = 0
        with self._connect(write=True) as db:
            for record in records:
                if not isinstance(record, Record):
                    raise ValueError('expected replica record')
                self._text(record.key)
                self._text(record.node)
                if (type(record.tick) is not int or not 0 < record.tick < TICK_LIMIT
                        or (record.value is not None and not isinstance(record.value, bytes))):
                    raise ValueError('invalid replica record')
                seen = max(seen, record.tick)
                row = db.execute('SELECT tick,node,value FROM records WHERE key=?',
                                 (record.key,)).fetchone()
                if row is None or record.stamp > row[:2]:
                    self._save(db, record)
                    changed += 1
                elif record.stamp == row[:2] and record.value != row[2]:
                    raise ConflictingStamp(record.key)
            db.execute('UPDATE replica SET tick=MAX(tick,?) WHERE id=1', (seen,))
        return changed

    # -------------------------------------------------------------- frame API

    def export_frame(self):
        self._require_managed()
        with self._connect() as db:
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            records = tuple(Record(*row) for row in
                            db.execute('SELECT key,tick,node,value FROM records ORDER BY key'))
            return Frame(epoch, self.node, records)

    def merge_frame(self, frame):
        self._require_managed()
        if not isinstance(frame, Frame):
            raise ValueError('expected replication frame')
        if type(frame.epoch) is not int or not 0 < frame.epoch < TICK_LIMIT:
            raise ValueError('invalid frame epoch')
        self._check_name(frame.source)
        if not isinstance(frame.records, tuple):
            raise ValueError('frame records must be a tuple')
        if frame.source != self._peer:
            raise ReplicationRejected('wrong_peer')
        with self._connect(write=True) as db:
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            if frame.epoch != epoch:
                raise ReplicationRejected('wrong_epoch')
            if len(frame.records) > MAX_RECORDS:
                raise ValueError('too many frame records')
            keys = set()
            for record in frame.records:
                self._validate_managed_record(record)
                if record.key in keys:
                    raise ValueError('duplicate frame key')
                keys.add(record.key)
            changed = 0
            seen = 0
            count = db.execute('SELECT COUNT(*) FROM records').fetchone()[0]
            for record in frame.records:
                seen = max(seen, record.tick)
                row = db.execute('SELECT tick,node,value FROM records WHERE key=?',
                                (record.key,)).fetchone()
                if row is None or record.stamp > row[:2]:
                    if row is None:
                        if count >= MAX_RECORDS:
                            raise ValueError('record limit exceeded')
                        count += 1
                    self._save(db, record)
                    changed += 1
                elif record.stamp == row[:2] and record.value != row[2]:
                    raise ConflictingStamp(record.key)
            db.execute('UPDATE replica SET tick=MAX(tick,?) WHERE id=1', (seen,))
        return changed

    def compact(self):
        self._require_role('primary')
        with self._connect(write=True) as db:
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            reclaimed = db.execute(
                'SELECT COUNT(*) FROM records WHERE value IS NULL').fetchone()[0]
            if reclaimed:
                db.execute('DELETE FROM records WHERE value IS NULL')
                epoch += 1
                db.execute('UPDATE managed SET epoch=? WHERE id=1', (epoch,))
                self._epoch = epoch
            return epoch, reclaimed

    # --------------------------------------------------------------- repair API

    def _repair_lock_path(self):
        return f'{self.path}.repair'

    def _acquire_repair_lock(self):
        fd = os.open(self._repair_lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                os.close(fd)
                raise ValueError('a repair is already in progress')
        return fd

    @staticmethod
    def _release_repair_lock(fd):
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(fd)

    @staticmethod
    def _value_descriptor(value):
        """Return ``(size, digest)``; both ``None`` for a tombstone."""
        if value is None:
            return None, None
        return len(value), hashlib.sha256(value).digest()

    @contextmanager
    def open_repair(self):
        """Expose one committed source view as an on-demand repair offer.

        The returned ``fetch`` serves only live values listed on the manifest,
        reading them from the same read snapshot that produced the manifest.
        Bodies are yielded one at a time so a 72 MiB process can repair a much
        larger source database.
        """
        self._require_managed()
        lock = self._acquire_repair_lock()
        db = sqlite3.connect(self.path, timeout=2)
        cursor = None
        try:
            db.isolation_level = None
            mode = db.execute('PRAGMA journal_mode').fetchone()[0]
            if str(mode).lower() != 'wal':
                db.execute('PRAGMA journal_mode=WAL')
            db.execute('BEGIN')
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            tick = db.execute('SELECT tick FROM replica WHERE id=1').fetchone()[0]
            entries = []
            cursor = db.execute(
                'SELECT key,tick,node,value FROM records ORDER BY key')
            while True:
                row = cursor.fetchone()
                if row is None:
                    break
                key, record_tick, node, value = row
                size, digest = self._value_descriptor(value)
                entries.append(RepairEntry(key, record_tick, node, size, digest))
            cursor.close()
            cursor = None
            offer = RepairOffer(epoch, self.node, tick, tuple(entries))
            yield offer, lambda keys: self._repair_fetch(db, offer, keys)
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except sqlite3.Error:
                    pass
            try:
                if db.in_transaction:
                    db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            db.close()
            self._release_repair_lock(lock)

    def _repair_fetch(self, db, offer, keys):
        if not isinstance(keys, tuple) or not keys:
            raise ValueError('repair fetch needs a nonempty tuple of keys')
        lookup = {entry.key: entry for entry in offer.entries}
        previous = None
        for key in keys:
            self._check_name(key)
            if previous is not None and key <= previous:
                raise ValueError('repair fetch keys must be strictly ascending')
            previous = key
            entry = lookup.get(key)
            if entry is None or entry.size is None:
                raise ValueError('repair fetch accepts only live manifest keys')

        def records():
            for key in keys:
                entry = lookup[key]
                row = db.execute(
                    'SELECT tick,node,value FROM records WHERE key=?', (key,)).fetchone()
                if row is None:
                    raise ReplicationRejected('repair_stale')
                tick, node, value = row
                if (tick, node) != (entry.tick, entry.node):
                    raise ReplicationRejected('repair_stale')
                size, digest = self._value_descriptor(value)
                if size is None or size != entry.size or digest != entry.digest:
                    raise ReplicationRejected('repair_stale')
                yield Record(key, tick, node, value)

        return records()

    @staticmethod
    def _repair_decision(entry, target):
        """Decide what one manifest entry does against a target descriptor.

        ``target`` is ``None`` (key absent) or ``(tick, node, size, digest)``
        with ``size``/``digest`` equal to ``None`` for a tombstone.  Raises
        :class:`ConflictingStamp` when both sites hold the same stamp with
        different content or deletion state.
        """
        if target is None:
            return 'tombstone' if entry.size is None else 'body'
        tick, node, size, digest = target
        source_stamp = (entry.tick, entry.node)
        target_stamp = (tick, node)
        target_live = size is not None
        same = (entry.size is not None and target_live
                and entry.size == size and entry.digest == digest)
        if source_stamp > target_stamp:
            if entry.size is None:
                return 'tombstone'
            return 'reuse' if same else 'body'
        if source_stamp == target_stamp:
            if entry.size is None and not target_live:
                return 'keep'
            if same:
                return 'keep'
            raise ConflictingStamp(entry.key)
        return 'keep'

    def _validate_repair_offer(self, offer):
        if not isinstance(offer, RepairOffer):
            raise ReplicationRejected('invalid_repair')
        if type(offer.epoch) is not int or not 0 < offer.epoch < TICK_LIMIT:
            raise ReplicationRejected('invalid_repair')
        try:
            self._check_name(offer.source)
        except ValueError:
            raise ReplicationRejected('invalid_repair') from None
        if offer.source != self._peer:
            raise ReplicationRejected('wrong_peer')
        if type(offer.tick) is not int or not 0 <= offer.tick < TICK_LIMIT:
            raise ReplicationRejected('invalid_repair')
        if not isinstance(offer.entries, tuple):
            raise ReplicationRejected('invalid_repair')
        if len(offer.entries) > MAX_RECORDS:
            raise ReplicationRejected('invalid_repair')
        previous = None
        entries = {}
        for entry in offer.entries:
            if not isinstance(entry, RepairEntry):
                raise ReplicationRejected('invalid_repair')
            try:
                self._check_name(entry.key)
                self._check_name(entry.node)
            except ValueError:
                raise ReplicationRejected('invalid_repair') from None
            if previous is not None and entry.key <= previous:
                raise ReplicationRejected('invalid_repair')
            previous = entry.key
            if type(entry.tick) is not int or not 0 < entry.tick < TICK_LIMIT:
                raise ReplicationRejected('invalid_repair')
            if entry.tick > offer.tick:
                raise ReplicationRejected('invalid_repair')
            if entry.size is None:
                if entry.digest is not None:
                    raise ReplicationRejected('invalid_repair')
            else:
                if type(entry.size) is not int or not 0 <= entry.size <= MAX_VALUE_BYTES:
                    raise ReplicationRejected('invalid_repair')
                if not isinstance(entry.digest, bytes) or len(entry.digest) != 32:
                    raise ReplicationRejected('invalid_repair')
            entries[entry.key] = entry
        return entries

    def _repair_plan(self, offer):
        """Compare the manifest with one committed target view.

        Returns the live keys whose bodies this attempt must request.
        """
        requested = []
        with self._connect() as db:
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            if epoch != offer.epoch:
                raise ReplicationRejected('wrong_epoch')
            cursor = db.execute(
                'SELECT key,tick,node,value FROM records ORDER BY key')
            row = cursor.fetchone()
            try:
                for entry in offer.entries:
                    while row is not None and row[0] < entry.key:
                        row = cursor.fetchone()
                    target = None
                    if row is not None and row[0] == entry.key:
                        size, digest = self._value_descriptor(row[3])
                        target = (row[1], row[2], size, digest)
                        row = cursor.fetchone()
                    if self._repair_decision(entry, target) == 'body':
                        requested.append(entry.key)
            finally:
                cursor.close()
        return requested

    @contextmanager
    def _repair_staging(self):
        fd, path = tempfile.mkstemp(prefix='replica-repair-', suffix='.db')
        os.close(fd)
        db = sqlite3.connect(path, timeout=2)
        try:
            db.isolation_level = None
            db.execute('CREATE TABLE staged '
                       '(key TEXT PRIMARY KEY, tick INTEGER, node TEXT, value BLOB)')
            yield db
        finally:
            db.close()
            try:
                os.unlink(path)
            except OSError:
                pass

    def _repair_stage_bodies(self, staging, entries, requested, fetch):
        if not requested:
            return
        iterator = fetch(tuple(requested))
        if not hasattr(iterator, '__next__'):
            raise ReplicationRejected('invalid_repair')
        try:
            for key in requested:
                try:
                    record = next(iterator)
                except StopIteration:
                    raise ReplicationRejected('invalid_repair') from None
                if not isinstance(record, Record) or record.key != key:
                    raise ReplicationRejected('invalid_repair')
                entry = entries[key]
                if (record.tick, record.node) != (entry.tick, entry.node):
                    raise ReplicationRejected('invalid_repair')
                value = record.value
                if not isinstance(value, bytes):
                    raise ReplicationRejected('invalid_repair')
                size, digest = self._value_descriptor(value)
                if size != entry.size or digest != entry.digest:
                    raise ReplicationRejected('invalid_repair')
                staging.execute('INSERT INTO staged VALUES (?,?,?,?)',
                                (key, record.tick, record.node, value))
            try:
                next(iterator)
            except StopIteration:
                pass
            else:
                raise ReplicationRejected('invalid_repair')
        finally:
            close = getattr(iterator, 'close', None)
            if close is not None:
                close()

    def _repair_commit(self, offer, entries, staging):
        with self._connect(write=True) as db:
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            if epoch != offer.epoch:
                raise ReplicationRejected('wrong_epoch')
            known = {}
            cursor = db.execute(
                'SELECT key,tick,node,value FROM records ORDER BY key')
            try:
                while True:
                    row = cursor.fetchone()
                    if row is None:
                        break
                    size, digest = self._value_descriptor(row[3])
                    known[row[0]] = (row[1], row[2], size, digest)
            finally:
                cursor.close()
            total = db.execute('SELECT COUNT(*) FROM records').fetchone()[0]
            changed = 0
            restart = False
            # Bring the current committed view into the same shape as the plan
            # and then apply each winning entry; the read cursor is closed first
            # so point lookups and writes never race the scan.
            for entry in offer.entries:
                decision = self._repair_decision(entry, known.get(entry.key))
                if decision == 'keep':
                    continue
                staged = None
                if staging is not None and entry.size is not None:
                    staged = staging.execute(
                        'SELECT tick,node,value FROM staged WHERE key=?',
                        (entry.key,)).fetchone()
                if decision == 'body':
                    if staged is None:
                        restart = True
                        break
                    value = staged[2]
                elif decision == 'reuse':
                    if staged is not None:
                        value = staged[2]
                    else:
                        row = db.execute(
                            'SELECT value FROM records WHERE key=?',
                            (entry.key,)).fetchone()
                        value = None if row is None else row[0]
                        size, digest = self._value_descriptor(value)
                        if size != entry.size or digest != entry.digest:
                            restart = True
                            break
                else:  # tombstone
                    value = None
                self._save(db, Record(entry.key, entry.tick, entry.node, value))
                changed += 1
                if known.get(entry.key) is None:
                    total += 1
            if restart:
                raise _RepairRestart()
            if total > MAX_RECORDS:
                raise ReplicationRejected('record_limit')
            db.execute('UPDATE replica SET tick=MAX(tick,?) WHERE id=1', (offer.tick,))
        return changed

    def _repair_once(self, open_remote):
        with open_remote() as pair:
            offer, fetch = pair
            entries = self._validate_repair_offer(offer)
            requested = self._repair_plan(offer)
            if requested:
                with self._repair_staging() as staging:
                    self._repair_stage_bodies(staging, entries, requested, fetch)
                    changed = self._repair_commit(offer, entries, staging)
            else:
                changed = self._repair_commit(offer, entries, None)
            return offer.tick, changed

    def repair_from(self, open_remote):
        self._require_managed()
        if not callable(open_remote):
            raise ValueError('expected a repair context factory')
        lock = self._acquire_repair_lock()
        try:
            for attempt in range(2):
                try:
                    return self._repair_once(open_remote)
                except _RepairRestart:
                    if attempt == 1:
                        raise ReplicationRejected('repair_stale') from None
                except ReplicationRejected as exc:
                    # The source could not serve a listed revision; a fresh
                    # manifest may already describe the newer local state.
                    if exc.reason != 'repair_stale' or attempt == 1:
                        raise
        finally:
            self._release_repair_lock(lock)



    def _acquire_rebuild_lock(self):
        lock_path = f'{self.path}.rebuild'
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                os.close(fd)
                raise ValueError('a rebuild stream is already open')
        return fd, lock_path

    @staticmethod
    def _release_rebuild_lock(lock):
        fd, _ = lock
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(fd)

    @staticmethod
    def _iter_rebuild(cursor):
        while True:
            row = cursor.fetchone()
            if row is None:
                return
            yield Record(*row)

    @contextmanager
    def open_rebuild(self):
        self._require_role('primary')
        lock = self._acquire_rebuild_lock()
        db = sqlite3.connect(self.path, timeout=2)
        try:
            db.isolation_level = None
            mode = db.execute('PRAGMA journal_mode').fetchone()[0]
            if str(mode).lower() != 'wal':
                db.execute('PRAGMA journal_mode=WAL')
            db.execute('BEGIN')
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            tick = db.execute('SELECT tick FROM replica WHERE id=1').fetchone()[0]
            count = db.execute('SELECT COUNT(*) FROM records').fetchone()[0]
            # The cursor and the header above belong to one read snapshot.  In WAL
            # mode a concurrent writer may commit without invalidating that snapshot.
            cursor = db.execute(
                'SELECT key,tick,node,value FROM records ORDER BY key')
            header = RebuildHeader(epoch, self.node, self._members[1], count, tick)
            iterator = self._iter_rebuild(cursor)
            try:
                yield header, iterator
            finally:
                iterator.close()
                cursor.close()
        finally:
            try:
                if db.in_transaction:
                    db.execute('ROLLBACK')
            except sqlite3.Error:
                pass
            db.close()
            self._release_rebuild_lock(lock)

    def install_rebuild(self, header, records):
        self._require_role('standby')
        if not isinstance(header, RebuildHeader):
            raise ReplicationRejected('invalid_snapshot')
        for field in ('epoch', 'count', 'tick'):
            if type(getattr(header, field)) is not int:
                raise ReplicationRejected('invalid_snapshot')
        for field in ('source', 'target'):
            try:
                self._check_name(getattr(header, field))
            except ValueError:
                raise ReplicationRejected('invalid_snapshot') from None
        if not (0 < header.epoch < TICK_LIMIT and 0 <= header.count <= MAX_RECORDS
                and 0 <= header.tick < TICK_LIMIT):
            raise ReplicationRejected('invalid_snapshot')
        if header.count and header.tick == 0:
            raise ReplicationRejected('invalid_snapshot')
        if header.source != self._members[0] or header.target != self.node:
            raise ReplicationRejected('wrong_peer')
        with self._connect(write=True) as db:
            epoch = db.execute('SELECT epoch FROM managed WHERE id=1').fetchone()[0]
            if header.epoch <= epoch:
                raise ReplicationRejected('wrong_epoch')
            db.execute('DELETE FROM records')
            previous = None
            count = 0
            for record in records:
                try:
                    self._validate_managed_record(record)
                except ValueError:
                    raise ReplicationRejected('invalid_snapshot') from None
                if (previous is not None and record.key <= previous) or record.tick > header.tick:
                    raise ReplicationRejected('invalid_snapshot')
                previous = record.key
                self._save(db, record)
                count += 1
                if count > header.count or count > MAX_RECORDS:
                    raise ReplicationRejected('invalid_snapshot')
            if count != header.count:
                raise ReplicationRejected('invalid_snapshot')
            db.execute('UPDATE replica SET tick=? WHERE id=1', (header.tick,))
            db.execute('UPDATE managed SET epoch=? WHERE id=1', (header.epoch,))
            self._epoch = header.epoch
        return header.epoch

    # -------------------------------------------------------------- releases

    def _release_lock_path(self):
        return f'{self.path}.releases'

    def _acquire_release_lock(self):
        fd = os.open(self._release_lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                os.close(fd)
                raise ReplicationRejected('invalid_release')
        return fd

    @staticmethod
    def _release_payload_keys(payload):
        """Stream the keys referenced by one payload without keeping its values."""
        reader = _PayloadReader(payload)
        reader.take(len(_RELEASE_MAGIC))
        check_count = reader.u16()
        if check_count > RELEASE_CHECK_LIMIT:
            raise ValueError('too many release checks')
        keys = set()
        for _ in range(check_count):
            key = reader.take(reader.u16()).decode('utf-8')
            keys.add(key)
            flag = reader.take(1)
            if flag == b'\x00':
                continue
            if flag != b'\x01':
                raise ValueError('bad release check flag')
            reader.u64()
            reader.take(reader.u16())
        write_count = reader.u16()
        if not 1 <= write_count <= RELEASE_WRITE_LIMIT:
            raise ValueError('release must carry between one and sixteen writes')
        for _ in range(write_count):
            key = reader.take(reader.u16()).decode('utf-8')
            keys.add(key)
            flag = reader.take(1)
            if flag == b'\x01':
                reader.take(reader.u32())
            elif flag != b'\x00':
                raise ValueError('bad release write flag')
        if reader.pos != len(payload):
            raise ValueError('trailing bytes in release payload')
        return keys

    def _reevaluate_releases(self, db):
        """Replay every visible candidate from an empty configuration.

        The replay streams one payload at a time, so a process that fits one
        release (at most ~4 MiB of values) can judge arbitrarily large stores.
        Rows listed in release_staging belong to an uncommitted batch and stay
        invisible to every other connection.
        """
        cursor = db.execute(
            'SELECT c.tick,c.node,c.payload FROM release_candidates AS c '
            'WHERE NOT EXISTS (SELECT 1 FROM release_staging AS s '
            'WHERE s.tick=c.tick AND s.node=c.node) '
            'ORDER BY c.tick,c.node')
        current = {}
        results = []
        while True:
            row = cursor.fetchone()
            if row is None:
                break
            tick, node, payload = row
            rel = _decode_release(payload, self._members)
            applied = True
            for key, expected in rel.checks:
                if current.get(key) != expected:
                    applied = False
                    break
            if applied:
                for key, _value in rel.writes:
                    current[key] = (tick, node)
            results.append((tick, node, 'applied' if applied else 'blocked'))
        cursor.close()
        db.execute('DELETE FROM release_current')
        db.executemany('INSERT INTO release_current(key,tick,node) VALUES (?,?,?)',
                       tuple((key, stamp[0], stamp[1]) for key, stamp in current.items()))
        db.executemany('UPDATE release_candidates SET status=? WHERE tick=? AND node=?',
                       tuple((status, tick, node) for tick, node, status in results))

    def _release_value_at(self, db, key, tick, node):
        """Extract one key's value from the winning candidate's stored payload."""
        row = db.execute('SELECT payload FROM release_candidates WHERE tick=? AND node=?',
                         (tick, node)).fetchone()
        if row is None:
            return None
        rel = _decode_release(row[0], self._members)
        for write_key, value in rel.writes:
            if write_key == key:
                return value
        return None

    def _release_key_space(self, db):
        """Stream every payload once and collect the distinct referenced keys."""
        key_space = set()
        cursor = db.execute('SELECT payload FROM release_candidates')
        while True:
            row = cursor.fetchone()
            if row is None:
                break
            key_space |= self._release_payload_keys(row[0])
        cursor.close()
        return key_space

    def publish_release(self, checks, writes):
        self._require_managed()
        self._validate_release_shape(checks, writes)
        with self._connect(write=True) as db:
            if db.execute(
                    'SELECT COUNT(*) FROM release_candidates AS c WHERE c.node=? AND NOT EXISTS '
                    '(SELECT 1 FROM release_staging AS s WHERE s.tick=c.tick AND s.node=c.node)',
                    (self.node,)).fetchone()[0] >= RELEASE_NODE_LIMIT:
                raise ValueError('release candidate limit exceeded')
            keys = set(key for key, _ in checks) | set(key for key, _ in writes)
            if len(keys) > RELEASE_KEY_LIMIT:
                raise ValueError('release key limit exceeded')
            # The new candidate may introduce keys only seen by blocked or
            # staged candidates, so the global limit is checked against the
            # whole candidate set plus this publish's keys.
            if len(self._release_key_space(db) | keys) > RELEASE_KEY_LIMIT:
                raise ValueError('release key limit exceeded')
            tick = db.execute('SELECT tick FROM release_clock WHERE id=1').fetchone()[0] + 1
            if tick >= TICK_LIMIT:
                raise ValueError('release clock exhausted')
            for key, expected in checks:
                row = db.execute('SELECT tick,node FROM release_current WHERE key=?',
                                 (key,)).fetchone()
                current = None if row is None else (row[0], row[1])
                if current != expected:
                    raise ReplicationRejected('unsatisfied_release')
            rel = Release(tick, self.node, checks, writes)
            payload = _encode_release(rel)
            db.execute('UPDATE release_clock SET tick=? WHERE id=1', (tick,))
            db.execute('INSERT INTO release_candidates(tick,node,payload,status) '
                       'VALUES (?,?,?,\'applied\')', (tick, self.node, payload))
            self._reevaluate_releases(db)
            return rel

    def iter_releases(self):
        self._require_managed()
        return self._iter_releases()

    def _iter_releases(self):
        with self._connect() as db:
            cursor = db.execute(
                'SELECT c.tick,c.node,c.payload FROM release_candidates AS c '
                'WHERE c.node=? AND NOT EXISTS (SELECT 1 FROM release_staging AS s '
                'WHERE s.tick=c.tick AND s.node=c.node) ORDER BY c.tick,c.node',
                (self.node,))
            while True:
                row = cursor.fetchone()
                if row is None:
                    break
                rel = _decode_release(row[2], self._members)
                yield Release(row[0], row[1], rel.checks, rel.writes)
            cursor.close()

    def merge_releases(self, source, releases):
        self._require_managed()
        if not isinstance(source, str):
            raise ReplicationRejected('wrong_peer')
        if source not in self._members or source == self.node:
            raise ReplicationRejected('wrong_peer')
        if not hasattr(releases, '__next__'):
            raise ReplicationRejected('invalid_release')
        lock_fd = self._acquire_release_lock()
        staged = []
        consumed = 0
        try:
            try:
                # Drop leftovers of a batch whose process died before cleanup.
                # Staged rows are exactly those still listed in release_staging;
                # release_current only ever references visible candidates, so it
                # stays consistent after the orphaned rows disappear.
                with self._connect(write=True) as db:
                    db.execute(
                        'DELETE FROM release_candidates WHERE status=\'blocked\' '
                        'AND (tick,node) IN (SELECT tick,node FROM release_staging)')
                    db.execute('DELETE FROM release_staging')
                for item in releases:
                    consumed += 1
                    if consumed > RELEASE_BATCH_LIMIT:
                        raise ReplicationRejected('invalid_release')
                    if not isinstance(item, Release):
                        raise ReplicationRejected('invalid_release')
                    tick, node = item.tick, item.node
                    # Identity takes precedence: a record whose node is a valid
                    # name but not the claimed source is a wrong_peer rejection.
                    if isinstance(node, str) and node != self._peer:
                        raise ReplicationRejected('wrong_peer')
                    try:
                        self._validate_release_shape(item.checks, item.writes,
                                                     remote=True, stamp=(tick, node))
                        payload = _encode_release(item)
                    except ReplicationRejected:
                        raise
                    except ValueError:
                        raise ReplicationRejected('invalid_release')
                    with self._connect(write=True) as db:
                        row = db.execute(
                            'SELECT payload FROM release_candidates WHERE tick=? AND node=?',
                            (tick, node)).fetchone()
                        if row is not None:
                            if row[0] != payload:
                                raise ConflictingStamp((tick, node))
                            continue
                        per_node = db.execute(
                            'SELECT COUNT(*) FROM release_candidates WHERE node=?',
                            (node,)).fetchone()[0]
                        if per_node >= RELEASE_NODE_LIMIT:
                            raise ReplicationRejected('invalid_release')
                        try:
                            keys = self._release_payload_keys(payload)
                        except ValueError:
                            raise ReplicationRejected('invalid_release')
                        # Cheap early guard; the authoritative global check runs
                        # at commit time against the full candidate set.
                        known = {r[0] for r in
                                 db.execute('SELECT DISTINCT key FROM release_current')}
                        if len(known | keys) > RELEASE_KEY_LIMIT:
                            raise ReplicationRejected('invalid_release')
                        db.execute(
                            'INSERT INTO release_candidates(tick,node,payload,status) '
                            'VALUES (?,?,?,\'blocked\')', (tick, node, payload))
                        db.execute('INSERT INTO release_staging(tick,node) VALUES (?,?)',
                                   (tick, node))
                        staged.append((tick, node))
                with self._connect(write=True) as db:
                    visible_counts = dict(db.execute(
                        'SELECT c.node,COUNT(*) FROM release_candidates AS c '
                        'WHERE NOT EXISTS (SELECT 1 FROM release_staging AS s '
                        'WHERE s.tick=c.tick AND s.node=c.node) GROUP BY c.node'))
                    new_counts = dict(db.execute(
                        'SELECT node,COUNT(*) FROM release_staging s '
                        'JOIN release_candidates c USING(tick,node) GROUP BY node'))
                    for node, count in new_counts.items():
                        if visible_counts.get(node, 0) + count > RELEASE_NODE_LIMIT:
                            raise ReplicationRejected('invalid_release')
                    key_space = self._release_key_space(db)
                    if len(key_space) > RELEASE_KEY_LIMIT:
                        raise ReplicationRejected('invalid_release')
                    db.execute('DELETE FROM release_staging')
                    # Observed remote clocks advance the local release clock, so a
                    # later local publish ticks one above every committed release.
                    max_tick = db.execute(
                        'SELECT MAX(tick) FROM release_candidates').fetchone()[0]
                    if max_tick is not None:
                        db.execute('UPDATE release_clock SET tick=? WHERE id=1 AND tick<?',
                                   (max_tick, max_tick))
                    self._reevaluate_releases(db)
                    added = len(staged)
            except BaseException:
                if staged:
                    try:
                        with self._connect(write=True) as db:
                            db.executemany(
                                'DELETE FROM release_staging WHERE tick=? AND node=?', staged)
                            db.executemany(
                                'DELETE FROM release_candidates WHERE tick=? AND node=? '
                                'AND status=\'blocked\'', staged)
                    except sqlite3.Error:
                        pass
                raise
        finally:
            if fcntl is not None:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            os.close(lock_fd)
        return added

    def read_release(self, keys):
        self._require_managed()
        if not isinstance(keys, tuple) or len(keys) > RELEASE_READ_LIMIT:
            raise ValueError('read_release accepts up to sixteen keys in a tuple')
        unique = set()
        for key in keys:
            self._check_release_key(key)
            if key in unique:
                raise ValueError('read_release keys must be unique')
            unique.add(key)
        result = {}
        with self._connect() as db:
            for key in keys:
                row = db.execute('SELECT tick,node FROM release_current WHERE key=?',
                                 (key,)).fetchone()
                if row is None:
                    result[key] = (None, None)
                else:
                    result[key] = ((row[0], row[1]),
                                   self._release_value_at(db, key, row[0], row[1]))
        return result

    def release_status(self, revision):
        self._require_managed()
        self._check_revision(revision, self._members)
        tick, node = revision
        with self._connect() as db:
            row = db.execute(
                'SELECT c.status FROM release_candidates AS c WHERE c.tick=? AND c.node=? '
                'AND NOT EXISTS (SELECT 1 FROM release_staging AS s '
                'WHERE s.tick=c.tick AND s.node=c.node)', (tick, node)).fetchone()
        return None if row is None else row[0]
