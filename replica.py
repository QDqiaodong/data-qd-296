"""Durable last-writer-wins replication with explicit deletion records."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class Record:
    key: str
    tick: int
    node: str
    value: Optional[bytes]

    @property
    def stamp(self):
        return self.tick, self.node


class ConflictingStamp(ValueError):
    pass


class Replica:
    def __init__(self, path, node):
        self._text(node)
        self.path, self.node = path, node
        with self._connect(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS replica (id INTEGER PRIMARY KEY CHECK(id=1), node TEXT, tick INTEGER)')
            db.execute('INSERT OR IGNORE INTO replica VALUES (1,?,0)', (node,))
            if db.execute('SELECT node FROM replica').fetchone() != (node,):
                raise ValueError('node identity differs from existing database')
            db.execute('CREATE TABLE IF NOT EXISTS records (key TEXT PRIMARY KEY, tick INTEGER NOT NULL, '
                       'node TEXT NOT NULL, value BLOB)')

    @contextmanager
    def _connect(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _text(item):
        if not isinstance(item, str) or not item:
            raise ValueError('expected nonempty string')

    @staticmethod
    def _save(db, record):
        db.execute('INSERT INTO records VALUES (?,?,?,?) ON CONFLICT(key) DO UPDATE SET '
                   'tick=excluded.tick, node=excluded.node, value=excluded.value',
                   (record.key, record.tick, record.node, record.value))

    def _local(self, key, value):
        self._text(key)
        with self._connect(write=True) as db:
            tick = db.execute('SELECT tick FROM replica').fetchone()[0] + 1
            record = Record(key, tick, self.node, value)
            db.execute('UPDATE replica SET tick=? WHERE id=1', (tick,))
            self._save(db, record)
            return record

    def put(self, key, value):
        if not isinstance(value, bytes):
            raise ValueError('value must be bytes')
        return self._local(key, value)

    def delete(self, key):
        return self._local(key, None)

    def get(self, key):
        with self._connect() as db:
            row = db.execute('SELECT value FROM records WHERE key=?', (key,)).fetchone()
            return row[0] if row else None

    def export(self):
        with self._connect() as db:
            return tuple(Record(*row) for row in db.execute('SELECT key,tick,node,value FROM records ORDER BY key'))

    def merge(self, records):
        changed = 0
        seen = 0
        with self._connect(write=True) as db:
            for record in records:
                if not isinstance(record, Record):
                    raise ValueError('expected replica record')
                self._text(record.key)
                self._text(record.node)
                if (type(record.tick) is not int or not 0 < record.tick < 2**63
                        or (record.value is not None and not isinstance(record.value, bytes))):
                    raise ValueError('invalid replica record')
                seen = max(seen, record.tick)
                row = db.execute('SELECT tick,node,value FROM records WHERE key=?', (record.key,)).fetchone()
                if row is None or record.stamp > row[:2]:
                    self._save(db, record)
                    changed += 1
                elif record.stamp == row[:2] and record.value != row[2]:
                    raise ConflictingStamp(record.key)
            db.execute('UPDATE replica SET tick=MAX(tick,?) WHERE id=1', (seen,))
        return changed
