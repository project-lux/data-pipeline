"""What every store kept in Postgres shares, whatever it is a store of.

`PostgresStorage` is a second base class: a store is a cache
(`storage/cache/abstract.AbstractCache`) or a map by its first, and is kept
in Postgres by this one. It has:

* connections: what to connect with (`connection_settings`), and the two
  kinds a store reads and writes on, which differ on purpose. The maps
  share one connection in autocommit (`shared_connection`); the caches
  share a `ConnectionPool`, one connection to write on, whose transactions
  a caller can control, and one for server-side cursors. What the caches do
  with that control, holding writes back and replaying them, is theirs
  (`storage/cache/postgres.PoolManager`). `_own_connection` is outside both;
* the tables: a subclass gives the SQL (`TABLES`, `INDEXES`), `_ensure_schema`
  runs it when a table is missing;
* the native backup (``pg-copy``): each table the store names in
  `backup_tables` as a gzipped COPY file.
"""

import datetime
import gzip
import io
import logging
import os
import random
import threading
import time
from contextlib import closing, contextmanager

import psycopg2
import psycopg2.errors
import psycopg2.extensions
from psycopg2 import sql

from lux_pipeline.process.utils.io import BACKUP_GZIP_LEVEL, count_file_lines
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


def usable(conn):
    """Whether `conn` is a connection that is open (psycopg2 marks one it
    closed with ``closed``; a fake without the attribute counts as open)."""
    return conn is not None and not getattr(conn, "closed", False)


class ConnectionPool:
    """One process's two connections, shared by every store on the pool: one
    to read and write on, and one for server-side cursors (so two tables
    cannot be iterated at once). `make_pool` opens them for the first store
    that asks, and `get_conn` again after `put_all` closed them."""

    _instance = None
    _lock = threading.Lock()

    def __init__(self):
        self.conn = None
        self.iterating_conn = None
        self.pool = None
        # what ``psycopg2.connect`` is given
        self.params = None
        # The write connection commits per statement unless a caller has
        # taken control with set_autocommit(). Held here as well as on the
        # connection so it survives a connection being made later.
        self.write_autocommit = True

    @classmethod
    def get_instance(cls):
        if cls._instance is None:
            with cls._lock:
                # Double-check locking pattern
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance

    def make_pool(self, name, **params):
        """Open the connections with `params` (`connection_settings`),
        unless they are open."""
        if self.conn is None:
            self.params = params
            self.conn = self._connect()
            self.iterating_conn = self._connect()
            # Write connection only. The iterating connection carries
            # server-side cursors, which need a transaction to live in.
            self.conn.autocommit = self.write_autocommit
            self.pool = name

    def _connect(self):
        return psycopg2.connect(**self.params)

    def get_conn(self, name, itr=False):
        """The pool's write or iterating connection, made again when
        `put_all` closed it (the end of `merge_slice` closes every
        connection on the pool, and an update's worker calls it once a
        source): every cache on the pool asks here before each cursor."""
        if itr:
            if not usable(self.iterating_conn) and self.params:
                self.iterating_conn = self._connect()
            return self.iterating_conn
        if not usable(self.conn) and self.params:
            self.conn = self._connect()
            self.conn.autocommit = self.write_autocommit
        return self.conn

    def put_conn(self, name, close=False, itr=False):
        if close:
            if itr and self.iterating_conn is not None:
                self.iterating_conn.close()
                self.iterating_conn = None
            elif not itr and self.conn is not None:
                self.conn.close()
                self.conn = None

    def put_all(self, name):
        self.put_conn(self.pool, close=True)
        self.put_conn(self.pool, close=True, itr=True)

    def set_autocommit(self, on):
        """One transaction per statement, or one the caller controls.

        psycopg2 with autocommit off issues BEGIN as its own command when the
        connection is idle, and commit() sends COMMIT -- so a phase that
        commits per write pays two round trips per record that do no work. In
        reconcile a single-row indexed SELECT costs 227us, which puts those
        two at ~450us of a ~1100us acquire, over 43.8M records.

        It does not weaken the reasoning in process/phases/reconcile.py
        (reconcile_slice) about keeping row locks brief -- the opposite. In autocommit a lock lives from the
        statement to its implicit commit, which is shorter than holding it
        until an explicitly-issued COMMIT arrives a round trip later.

        Only ever the write connection; see make_pool().
        """
        self.write_autocommit = on
        if self.conn is None or self.conn.closed:
            return
        if self.conn.autocommit == on:
            return
        if on:
            # psycopg2 refuses to switch inside a transaction, and a read
            # leaves one open -- see PooledCache.end_read()
            self.conn.commit()
        self.conn.autocommit = on

class PostgresStorage:
    """A store whose rows are in Postgres tables: see the module. A
    subclass names its tables (`backup_tables`), gives the SQL that makes
    them, and has ``_conn_kw``, what ``psycopg2.connect`` is given
    (`_read_connection`), and ``conn``."""

    # The SQL that makes the store's tables, each CREATE ... IF NOT EXISTS,
    # and that makes the indexes a table is given only when it is new;
    # formatted with `_schema_names`.
    TABLES = ""
    INDEXES = ""

    # One connection per process per target and tag (`shared_connection`)
    _shared_connections = {}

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

    # --- connections ---

    @staticmethod
    def cache_defaults(configs):
        """The caches' settings, which the maps in Postgres share."""
        defaults = getattr(configs, "defaults", None) or {}
        return dict(defaults.get("cache") or getattr(configs, "caches", {}) or {})

    @staticmethod
    def connection_settings(settings, record=None):
        """What ``psycopg2.connect`` is given for `settings`: ``host``,
        ``port``, ``user``, ``password`` and ``dbname``, as a cache's record
        or the cache defaults have them. No host is the local socket; no
        user or database, $USER.

        `record` is a map's: its pgHost/pgPort/pgUser/pgDbname win.
        Deliberately not its ``host``/``port``: those were for maps kept in
        Redis (legacy), and an old record that still has them would point
        here at Redis' port."""
        record = record or {}
        kw = {"user": record.get("pgUser") or settings.get("user") or os.getenv("USER"),
              "dbname": record.get("pgDbname") or settings.get("dbname") or os.getenv("USER"),
              "keepalives": 1, "keepalives_idle": 30}
        host = record.get("pgHost", settings.get("host", ""))
        if host:
            kw["host"] = host
            kw["port"] = int(record.get("pgPort") or settings.get("port") or 5432)
            if settings.get("password"):
                kw["password"] = settings["password"]
        return kw

    @classmethod
    def shared_connection(cls, kw, tag="", async_commit=False):
        """A connection in autocommit, one per (target, tag) per process,
        shared by every map. Each worker already opens two for the record
        caches (`ConnectionPool`); a connection per map on top of that would
        be five a worker, or 240 at 48 workers against a max_connections of
        200. Sharing is safe here because every statement the maps issue
        runs in autocommit -- there is no transaction to interleave -- and
        streaming iteration opens a connection of its own.

        Not thread-safe, which matches the pipeline: one thread per process.

        `tag` separates connections that need different session settings --
        the reference queues want synchronous_commit off, which must not
        apply to the identity map sharing the same database. A tag is
        therefore only worth a connection when the setting would actually
        differ from the server's own; see `ReferenceMap._queue_connection`."""
        key = (tuple(sorted(kw.items())), tag)
        conn = cls._shared_connections.get(key)
        if not usable(conn):
            conn = psycopg2.connect(**kw)
            # Every statement its own transaction: writes have to be visible to
            # the other workers immediately, and a read must not leave a
            # transaction or a lock behind.
            conn.autocommit = True
            if async_commit:
                # In autocommit every merge is its own transaction, and its row
                # locks are held until the commit's WAL sync completes -- so on a
                # server where fsync costs milliseconds, 24 workers merging a
                # converging reference graph queue behind each other's syncs
                # rather than behind the work. These tables are rebuilt from
                # nothing every build, so their durability is worth nothing: a
                # crash loses a queue that gets refilled anyway.
                with conn.cursor() as cur:
                    cur.execute("SET synchronous_commit = off")
            cls._shared_connections[key] = conn
        return conn

    def _read_connection(self, config):
        """A map's settings and what it connects with, from its record
        `config` and the cache defaults: the postgres the pipeline already
        talks to."""
        defaults = self.cache_defaults(self.configs)
        self._read_settings(config, defaults)
        self._conn_kw = self.connection_settings(defaults, config)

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

    # --- the tables ---

    def _schema_names(self):
        """What `TABLES` and `INDEXES` are formatted with."""
        return {"table": self.backup_tables()[0]}

    def _has_table(self, table):
        """Whether there is a table (or an index) `table`."""
        with self.conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (table,))
            return cur.fetchone()[0] is not None

    def _has_column(self, table, column):
        with self.conn.cursor() as cur:
            cur.execute("SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = "
                        "to_regclass(%s) AND attname = %s AND NOT attisdropped)",
                        (table, column))
            return bool(cur.fetchone()[0])

    def _ensure_schema(self):
        """The store's tables made, when they are not there. Returns whether
        this made the first of them."""
        return self._ensure_tables(self.backup_tables(), self.TABLES, self.INDEXES)

    def _ensure_tables(self, tables, sql, indexes=""):
        """Run `sql` when one of `tables` is missing, with `indexes` only
        when the first is: it is empty then, so the builds are instant and
        nothing can be waiting on them. Returns whether the first was made
        here.

        Every worker opens every store within a few seconds, so several can
        find a table missing. IF NOT EXISTS does not settle that (the loser
        is refused by the catalogue's own unique index), so one that loses
        looks again: the statements are one transaction, and the winner's
        tables are all there."""
        for attempt in range(3):
            missing = [t for t in tables if not self._has_table(t)]
            if not missing:
                return False
            new = tables[0] in missing
            logger.info(f"Making table{'s' if len(missing) > 1 else ''} {', '.join(missing)}")
            try:
                with self.conn.cursor() as cur:
                    cur.execute((sql + (indexes if new else "")).format(**self._schema_names()))
                if not self.conn.autocommit:
                    self.conn.commit()
                return new
            except (psycopg2.errors.UniqueViolation, psycopg2.errors.DuplicateTable,
                    psycopg2.errors.DuplicateObject):
                if not self.conn.autocommit:
                    self.conn.rollback()
                if attempt == 2:
                    raise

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
            n = count_file_lines(os.path.join(src_dir, spec["file"]), "gz")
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
            cur.execute(sql.SQL("DROP INDEX {}").format(sql.Identifier(name)))
        for name, _ in constraints:
            cur.execute(sql.SQL("ALTER TABLE {} DROP CONSTRAINT {}").format(
                sql.SQL(table), sql.Identifier(name)))
        return table, constraints, indexes

    @staticmethod
    def _recreate_indexes(cur, table, constraints, indexes):
        # a constraint's or an index's name, read from the catalogue, is
        # composed as an identifier (quoted, an inner " doubled); the table is
        # the store's own name (a StoreName), unquoted as in the TRUNCATE and
        # COPY beside it, and a definition is Postgres's own text
        for name, defn in constraints:
            cur.execute(sql.SQL("ALTER TABLE {} ADD CONSTRAINT {} {}").format(
                sql.SQL(table), sql.Identifier(name), sql.SQL(defn)))
        for _name, defn in indexes:
            cur.execute(defn)
