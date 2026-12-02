"""Durable last-writer-wins replication with explicit deletion records."""
import os
import sqlite3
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

    # ------------------------------------------------------------ rebuild API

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
