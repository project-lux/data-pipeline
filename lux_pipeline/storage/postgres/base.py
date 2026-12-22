"""What every store kept in Postgres shares, whatever it is a store of.

`PostgresStorage` is a second base class: a store is a cache
(`storage/cache/abstract.AbstractCache`) or a map by its first, and is kept
in Postgres by this one. It has the store's connections of its own, outside
the one it reads and writes with, and the native backup (``pg-copy``): each
table the store names in `backup_tables` as a gzipped COPY file.

How a store connects for its everyday reads and writes is not here, and
differs on purpose: the caches share a pool whose writes may be deferred
(`storage/cache/postgres.PoolManager`), the maps a connection in autocommit
(`storage/idmap/postgres._connect`).
"""

import datetime
import gzip
import io
import logging
import os
import random
import time
from contextlib import closing, contextmanager

import psycopg2
import psycopg2.extensions

from lux_pipeline.process.utils.io import BACKUP_GZIP_LEVEL, count_gzip_lines
from lux_pipeline.progress import null_progress

logger = logging.getLogger("lux_pipeline")

# The format a manifest entry names (process/backup)
PG_COPY = "pg-copy"


def copy_text(value):
    """One field in COPY text format: ``\\N`` for None, and the four
    characters that would shift a column escaped."""
    if value is None:
        return "\\N"
    if isinstance(value, (datetime.datetime, datetime.date)):
        value = value.isoformat()
    s = str(value)
    return (s.replace("\\", "\\\\").replace("\t", "\\t")
             .replace("\n", "\\n").replace("\r", "\\r"))


class CountingWriter(io.RawIOBase):
    """A binary file wrapper that reports the lines written through it to
    `progress`, one call per write -- COPY TO hands over a buffer at a
    time, and every row ends in a newline (text format escapes the ones
    inside a value)."""

    def __init__(self, fh, progress=null_progress):
        self.fh = fh
        self.progress = progress
        self.lines = 0

    def writable(self):
        return True

    def write(self, b):
        if isinstance(b, str):
            b = b.encode("utf-8")
        n = b.count(b"\n")
        self.lines += n
        if n:
            self.progress(advance=n)
        return self.fh.write(b)


class CountingReader(io.RawIOBase):
    """A binary file wrapper for COPY FROM that reports lines read."""

    def __init__(self, fh, progress=null_progress):
        self.fh = fh
        self.progress = progress

    def readable(self):
        return True

    def read(self, size=-1):
        b = self.fh.read(size)
        n = b.count(b"\n")
        if n:
            self.progress(advance=n)
        return b

    def readline(self, size=-1):
        b = self.fh.readline(size)
        if b.endswith(b"\n"):
            self.progress(advance=1)
        return b


class LineReader(io.RawIOBase):
    """A readable binary stream over an iterator of text lines, for COPY
    FROM out of a generator without building the file in memory."""

    def __init__(self, lines):
        self.lines = iter(lines)
        self.buf = b""

    def readable(self):
        return True

    def _fill(self, size):
        while size < 0 or len(self.buf) < size:
            try:
                self.buf += next(self.lines).encode("utf-8")
            except StopIteration:
                break

    def read(self, size=-1):
        self._fill(size)
        if size < 0:
            out, self.buf = self.buf, b""
        else:
            out, self.buf = self.buf[:size], self.buf[size:]
        return out

    def readline(self, size=-1):
        while b"\n" not in self.buf:
            before = len(self.buf)
            self._fill(len(self.buf) + 1)
            if len(self.buf) == before:
                break
        i = self.buf.find(b"\n")
        end = len(self.buf) if i < 0 else i + 1
        out, self.buf = self.buf[:end], self.buf[end:]
        return out


class PostgresStorage:
    """A store whose rows are in Postgres tables: see the module. A
    subclass names its tables (`backup_tables`) and has ``_conn_kw``, what
    ``psycopg2.connect`` is given, or its own `_own_connection`."""

    # Two workers writing the same rows can be picked as a deadlock's victim.
    # It passes, so the statement is run again rather than the build killed:
    # this many times in all, each after a wait of about `deadlock_backoff`
    # seconds times the attempts so far. The configuration's keys of the same
    # names, on the store or on the cache defaults (`_read_settings`).
    deadlock_retries = 5
    deadlock_backoff = 0.05

    def _read_settings(self, *records):
        """The settings every store in Postgres has, each from the first of
        `records` that gives it, else the class's."""
        for name, as_type in (("deadlock_retries", int), ("deadlock_backoff", float)):
            for record in records:
                if record.get(name) is not None:
                    value = as_type(record[name])
                    if value < (1 if as_type is int else 0):
                        raise ValueError(f"{name} cannot be {value}")
                    setattr(self, name, value)
                    break

    def _deadlock_wait(self, attempt):
        """Before attempt `attempt` (from 0) is followed by another. Jittered,
        so two victims do not collide again in step."""
        time.sleep(self.deadlock_backoff * (attempt + 1) * (0.5 + random.random()))

    def _retrying(self, run, what, rollback=None):
        """``run()``, again when Postgres makes it a deadlock's victim; what
        it returns. `run` must be safe to repeat, and is called after
        `rollback` where the connection is not in autocommit. `what` names
        it for the error logged when the last attempt fails too."""
        for attempt in range(self.deadlock_retries):
            try:
                return run()
            except psycopg2.extensions.TransactionRollbackError as e:
                # the shared base of DeadlockDetected and SerializationFailure
                if rollback is not None:
                    rollback()
                if attempt == self.deadlock_retries - 1:
                    logger.error(f"{what}: deadlocked {self.deadlock_retries} times: {e}")
                    raise
                self._deadlock_wait(attempt)

    def backup_tables(self):
        """The names of the tables that are this store, in the order a
        backup lists them (a restore pairs them by position)."""
        raise NotImplementedError()

    # --- connections of its own ---

    def _own_connection(self):
        """A new connection, the caller's to close: for a transaction as
        long as a table, which must not hold up the shared one."""
        return psycopg2.connect(**self._conn_kw)

    @contextmanager
    def _streaming(self, name, itersize=10000):
        """A server-side cursor on a connection of its own.

        Named cursors need a transaction to live in, and a map's shared
        connection is in autocommit -- flipping it would pull the other map
        stores' statements into this transaction. Iteration here is rare and
        long-lived, so a dedicated connection is the right shape anyway."""
        with closing(self._own_connection()) as conn:
            cur = conn.cursor(name=name)
            cur.itersize = itersize
            try:
                yield cur
            finally:
                cur.close()
            conn.commit()

    # --- native backup and restore ---

    def backup_size(self):
        """Bytes the tables' rows occupy on disk, TOAST included and indexes
        not (COPY writes no index): about what their COPY files need before
        compression."""
        with closing(self._own_connection()) as conn, conn.cursor() as cur:
            cur.execute("SELECT coalesce(sum(pg_table_size(t::regclass)), 0) "
                        "FROM unnest(%s::text[]) t", (list(self.backup_tables()),))
            return int(cur.fetchone()[0])

    def backup(self, dest_dir, stem, progress=null_progress):
        """COPY each table to ``<stem>.<table>.copy.gz`` in `dest_dir`, all
        in one read-only REPEATABLE READ transaction, so they are consistent
        with each other. Returns the manifest entry's fields."""
        with closing(self._own_connection()) as conn:
            conn.autocommit = False
            conn.set_session(isolation_level=psycopg2.extensions.ISOLATION_LEVEL_REPEATABLE_READ,
                             readonly=True)
            specs = []
            try:
                with conn.cursor() as cur:
                    for table in self.backup_tables():
                        cols = self._table_columns(cur, table)
                        fn = f"{stem}.{table}.copy.gz"
                        with gzip.open(os.path.join(dest_dir, fn), "wb",
                                       compresslevel=BACKUP_GZIP_LEVEL) as gz:
                            out = CountingWriter(gz, progress)
                            cur.copy_expert(f"COPY {table} ({', '.join(cols)}) TO STDOUT", out)
                        specs.append({"table": table, "file": fn, "columns": cols,
                                      "rows": out.lines})
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        return {"format": PG_COPY, "files": [s["file"] for s in specs],
                "rows": sum(s["rows"] for s in specs), "extra": {"tables": specs}}

    def restore(self, src_dir, entry, progress=null_progress):
        """Replace the tables' rows with a `backup` entry's, in one
        transaction (`_replace_rows`); the rows loaded. The tables are the
        store's own, whatever the names in the backup (a scratch
        ``tableName``). Every column in the backup must exist in the table;
        a column the table has gained since (the registry's
        ``missing_since``) is left to its default."""
        specs = entry["extra"]["tables"]
        tables = self.backup_tables()
        if len(specs) != len(tables):
            raise ValueError(f"backup has {len(specs)} tables, the store {len(tables)}")
        handles = [gzip.open(os.path.join(src_dir, s["file"]), "rb") for s in specs]
        try:
            return self._replace_rows([(table, spec["columns"], CountingReader(fh, progress))
                                       for table, spec, fh in zip(tables, specs, handles)])
        finally:
            for fh in handles:
                fh.close()

    @staticmethod
    def check_files(src_dir, entry):
        """The problems with a `backup` entry's files: one whose rows are
        not as many as the manifest says."""
        problems = []
        for spec in entry["extra"]["tables"]:
            n = count_gzip_lines(os.path.join(src_dir, spec["file"]))
            if n != spec["rows"]:
                problems.append(f"{spec['file']}: {n:,} rows, manifest says {spec['rows']:,}")
        return problems

    def _replace_rows(self, loads):
        """Replace the contents of tables in one transaction on a connection
        of its own: drop their indexes and key constraints, TRUNCATE them
        together, COPY each from its stream, then rebuild the indexes and
        constraints as they were. A COPY into a bare table and an index
        build afterwards is several times faster than COPY into an indexed
        one at idmap scale, and DDL is transactional in Postgres: any
        failure -- a column the table lacks, a bad row, a duplicate key on
        the rebuild -- rolls back to the previous contents and indexes.

        `loads` is ``[(table, columns, binary stream)]``. Returns rows
        loaded."""
        total = 0
        with closing(self._own_connection()) as conn:
            conn.autocommit = False
            try:
                with conn.cursor() as cur:
                    for table, cols, _ in loads:
                        have = self._table_columns(cur, table)
                        if not set(cols) <= set(have):
                            raise ValueError(f"{table} has columns {have}; the rows to load "
                                             f"have {list(cols)}")
                    saved = [self._drop_indexes(cur, table) for table, _, _ in loads]
                    cur.execute(f"TRUNCATE {', '.join(t for t, _, _ in loads)}")
                    for table, cols, stream in loads:
                        cur.copy_expert(f"COPY {table} ({', '.join(cols)}) FROM STDIN", stream)
                        total += cur.rowcount
                    for s in saved:
                        self._recreate_indexes(cur, *s)
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
        return total

    @staticmethod
    def _table_columns(cur, table):
        cur.execute("SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass "
                    "AND attnum > 0 AND NOT attisdropped ORDER BY attnum", (table,))
        return [r[0] for r in cur.fetchall()]

    @staticmethod
    def _drop_indexes(cur, table):
        """Drop `table`'s indexes and its primary-key / unique constraints,
        returning what `_recreate_indexes` needs to put them back exactly."""
        cur.execute("SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
                    "WHERE conrelid = %s::regclass AND contype IN ('p', 'u') ORDER BY conname",
                    (table,))
        constraints = cur.fetchall()
        cur.execute("SELECT i.relname, pg_get_indexdef(i.oid) FROM pg_index x "
                    "JOIN pg_class i ON i.oid = x.indexrelid "
                    "WHERE x.indrelid = %s::regclass AND NOT EXISTS "
                    "(SELECT 1 FROM pg_constraint c WHERE c.conindid = i.oid) ORDER BY i.relname",
                    (table,))
        indexes = cur.fetchall()
        for name, _ in indexes:
            cur.execute(f'DROP INDEX "{name}"')
        for name, _ in constraints:
            cur.execute(f'ALTER TABLE {table} DROP CONSTRAINT "{name}"')
        return table, constraints, indexes

    @staticmethod
    def _recreate_indexes(cur, table, constraints, indexes):
        for name, defn in constraints:
            cur.execute(f'ALTER TABLE {table} ADD CONSTRAINT "{name}" {defn}')
        for _name, defn in indexes:
            cur.execute(defn)
