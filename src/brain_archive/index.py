import os
import sqlite3
import tempfile
from contextlib import contextmanager


class Table:
    def __init__(self, database, name):
        self.database, self.name = database, name
        database.execute(
            f"CREATE TABLE {name} (id TEXT PRIMARY KEY, digest BLOB, position INTEGER) WITHOUT ROWID"
        )

    def add(self, key, digest):
        cursor = self.database.execute(
            f"INSERT OR IGNORE INTO {self.name} VALUES (?, ?, 0)", (key, digest)
        )
        return cursor.rowcount == 1

    def put(self, items, position):
        self.database.executemany(
            f"INSERT OR REPLACE INTO {self.name} VALUES (?, ?, ?)",
            ((key, digest, position) for key, digest in items),
        )

    def remove(self, keys):
        self.database.executemany(
            f"DELETE FROM {self.name} WHERE id = ?", ((key,) for key in keys)
        )

    def get(self, key):
        return self.database.execute(
            f"SELECT digest, position FROM {self.name} WHERE id = ?", (key,)
        ).fetchone()

    def count(self):
        return self.database.execute(f"SELECT count(*) FROM {self.name}").fetchone()[0]

    def digests(self):
        for (digest,) in self.database.execute(f"SELECT digest FROM {self.name} ORDER BY id"):
            yield digest

    def missing_from(self, other):
        query = f"SELECT id FROM {self.name} EXCEPT SELECT id FROM {other.name} ORDER BY id"
        for (key,) in self.database.execute(query):
            yield key


class References:
    def __init__(self, database, name):
        self.database, self.name = database, name
        database.execute(f"CREATE TABLE {name} (a TEXT, b TEXT)")

    def add(self, first, second=None):
        self.database.execute(f"INSERT INTO {self.name} VALUES (?, ?)", (first, second))

    def dangling(self, target):
        if target is None:
            return self.database.execute(f"SELECT count(*) FROM {self.name}").fetchone()[0]
        missing = f"NOT EXISTS (SELECT 1 FROM {target.name} WHERE id = {self.name}.%s)"
        query = (
            f"SELECT count(*) FROM {self.name} WHERE {missing % 'a'} "
            f"OR (b IS NOT NULL AND {missing % 'b'})"
        )
        return self.database.execute(query).fetchone()[0]


class Index:
    def __init__(self, database):
        self.database, self.created = database, 0

    def _name(self):
        self.created += 1
        return f"t{self.created}"

    def table(self):
        return Table(self.database, self._name())

    def references(self):
        return References(self.database, self._name())


@contextmanager
def open_index(folder):
    handle, path = tempfile.mkstemp(prefix=".index-", dir=folder)
    os.close(handle)
    database = sqlite3.connect(path, isolation_level=None)
    try:
        database.execute("PRAGMA journal_mode = OFF")
        database.execute("PRAGMA synchronous = OFF")
        database.execute("BEGIN")
        yield Index(database)
    finally:
        database.close()
        os.unlink(path)
