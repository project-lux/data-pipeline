import logging
import datetime
import random
import threading
import time
from contextlib import contextmanager

import psycopg2
import ujson

logger = logging.getLogger("lux_pipeline")

# Parallel workers upserting the same row can be picked as a deadlock victim.
# It is transient, so retry the statement rather than killing the build.
DEADLOCK_RETRIES = 5
DEADLOCK_BACKOFF = 0.05
# While deferring, a deadlock rolls back the whole batch. It is replayed this
# many times in one transaction; if it deadlocks again, its writes are
# committed one statement at a time instead (PoolManager.commit_singly), so
# no row lock is held across statements and nothing is lost. A batch that
# deadlocks twice means workers are writing the same keys (duplicates in a
# load's input), and replaying it whole again would only collide again.
DEFERRED_REPLAYS = 2
from psycopg2.extras import Json, RealDictCursor

from lux_pipeline.progress import null_progress
from lux_pipeline.storage.cache.abstract import METADATA_FIELDS, AbstractCache
from lux_pipeline.storage.backup import pg_copy_in, pg_copy_out, pg_size


def _fmt_bytes(n):
    """GB for the tables this is really about, MB below that."""
    n = float(n or 0)
    return f"{n / 1e9:.1f}GB" if n >= 1e9 else f"{n / 1e6:.0f}MB"


def _dumps(obj):
    """Serialiser for the jsonb columns. ~1.7x faster than the stdlib json
    psycopg2 uses by default, which showed up as `iterencode` in the reconcile
    profile. escape_forward_slashes stays off: postgres parses either form to
    the same jsonb, but escaping every / would inflate these URI-heavy
    documents on the wire for nothing."""
    return ujson.dumps(obj, escape_forward_slashes=False)


# Reading is the same swap in the other direction. Global because psycopg2
# resolves the jsonb typecaster per connection at connect time and the caches
# open theirs in PoolManager; the gain here is smaller than on the write side
# (~1.1x at our document sizes) so this is the half to drop if it ever gets in
# the way.
psycopg2.extras.register_default_jsonb(globally=True, loads=ujson.loads)

#
# How to index into JSONB arrays:
# SELECT identifier FROM ycba_record_cache,
#    jsonb_array_elements(data -> 'produced_by'->'carried_out_by') ids
#    WHERE ids->>'id' = 'https://ycba-lux.s3.amazonaws.com/v3/person/00/00628d01-deea-4811-b262-5ea81b732fba.json'
#

# How to dump the databases using pg_dump:
# pg_dump -U USER -F c --clean --no-owner -t aat_data_cache record_cache > aat_data_cache.pgdump
# pg_restore -a -U pipeline -W --host HOST -d DATABASE wof_data_cache.pgdump

# We actually only need two connections per process -- one to stay open for iteration, and one to read/write.
# This means we can't iterate two different tables at the same time, but that's fine.


def usable(conn):
    """Whether `conn` is a connection that is open (psycopg2 marks one it
    closed with ``closed``; a fake without the attribute counts as open)."""
    return conn is not None and not getattr(conn, "closed", False)


class PoolManager(object):
    _instance = None
    _lock = threading.Lock()

    def __init__(self):
        self.conn = None
        self.iterating_conn = None
        self.pool = None
        # When True, PooledCache.set() leaves the transaction open and
        # commits are driven by checkpoint()/flush() instead. Every cache in
        # the process shares self.conn, so the deferral state and the write
        # count are necessarily process-wide -- which is the point: one
        # commit then covers a merged record and everything written with it,
        # so another worker never sees a half-written record.
        self.deferring = False
        self.commit_every = 0
        self.pending_writes = 0
        # Rows per multi-row upsert while deferring; 0 means one statement
        # per record, as before. Set by defer_commits(batch=N).
        self.batch_rows = 0
        # The write connection commits per statement unless a caller has
        # taken control with defer_commits(). Held here as well as on the
        # connection so it survives a connection being made later.
        self.write_autocommit = True
        # Caches holding buffered rows. Every write in the process shares one
        # connection and one commit, so the buffers have to be landed
        # together -- a commit that took some caches' rows and left others
        # buffered would break the guarantee defer_commits() exists for.
        self._pending = []
        # Statements executed since the last commit while deferring. A
        # deadlock aborts the whole transaction, not just the statement that
        # lost, so without these the batch is simply gone; with them it can
        # be replayed. Bounded by commit_every, which is therefore also the
        # bound on how many records are held in memory at once.
        self.deferred_stmts = []
        # deadlocked batches committed one statement at a time, and their
        # statements: reported by resume_commits()
        self.singly_batches = 0
        self.singly_stmts = 0

    @classmethod
    def get_instance(cls):
        if cls._instance is None:
            with cls._lock:
                # Double-check locking pattern
                if cls._instance is None:
                    cls._instance = PoolManager()
        return cls._instance

    def make_pool(self, name, host=None, port=None, user=None, password=None, dbname=None):
        if self.conn is None:
            # kept so a connection put_all closed can be made again
            self.params = {"host": host, "port": port, "user": user, "password": password,
                           "dbname": dbname}
            self.conn = self._connect()
            self.iterating_conn = self._connect()
            # Write connection only. The iterating connection carries
            # server-side cursors, which need a transaction to live in.
            self.conn.autocommit = self.write_autocommit
            self.pool = name

    def _connect(self):
        p = self.params
        if p.get("host"):
            # TCP/IP
            return psycopg2.connect(host=p["host"], port=p["port"], user=p["user"],
                                    password=p["password"], dbname=p["dbname"])
        # local socket
        return psycopg2.connect(user=p["user"], dbname=p["dbname"])

    def get_conn(self, name, itr=False):
        """The pool's write or iterating connection, made again when
        `put_all` closed it (the end of `merge_slice` closes every
        connection on the pool, and an update's worker calls it once a
        source): every cache on the pool asks here before each cursor."""
        if itr:
            if not usable(self.iterating_conn) and getattr(self, "params", None):
                self.iterating_conn = self._connect()
            return self.iterating_conn
        if not usable(self.conn) and getattr(self, "params", None):
            self.conn = self._connect()
            self.conn.autocommit = self.write_autocommit
        return self.conn

    def put_conn(self, name, close=False, itr=False):
        if close:
            if itr and self.iterating_conn is not None:
                self.iterating_conn.close()
                self.iteration_conn = None
            elif not itr and self.conn is not None:
                self.conn.close()
                self.conn = None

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

    def register_pending(self, cache):
        """Note that `cache` is holding rows that must land before a commit."""
        if cache not in self._pending:
            self._pending.append(cache)

    def flush_pending(self):
        """Emit every buffered row, across all caches in this process."""
        while self._pending:
            self._pending.pop()._emit_batch()

    def pending_total(self):
        """Writes since the last commit, buffered rows included -- so
        commit_every keeps meaning records, not statements."""
        return self.pending_writes + sum(len(c._batch) for c in self._pending)

    def commit_all(self):
        # Buffered rows first: a commit has to cover whole records, not
        # whichever writes happened to have been emitted already
        self.flush_pending()
        # Commit everything outstanding on the shared write connection. In
        # autocommit each statement has already committed itself.
        if self.conn is not None and not self.conn.autocommit:
            self.conn.commit()
        self.pending_writes = 0
        # committed, so there is nothing left to replay
        self.deferred_stmts.clear()

    def record_deferred(self, qry, params, rows=1):
        self.deferred_stmts.append((qry, params))
        # rows, not statements: one batched upsert carries many records and
        # commit_every is expressed in records
        self.pending_writes += rows

    def replay_deferred(self):
        """Re-execute the deferred batch after a rollback threw it away.

        Only upserts are ever deferred (see PooledCache.set), so replaying a
        statement that had already landed before the rollback is a no-op --
        which is what makes recovering from a deadlock possible at all
        rather than just reporting the loss."""
        if self.conn is None or not self.deferred_stmts:
            return
        with self.conn.cursor() as cursor:
            for (qry, params) in self.deferred_stmts:
                cursor.execute(qry, params)
        self.pending_writes = len(self.deferred_stmts)

    def commit_singly(self, extra=()):
        """After a rollback: run the deferred batch, then `extra` (``(query,
        params)`` pairs), each statement in a transaction of its own,
        committed at once. Holding no lock past its own statement, none of
        them can be part of a deadlock cycle for long; each is still
        retried. Leaves nothing deferred. Returns the statements run.

        Every deferred statement is an upsert, so one that had landed before
        the rollback changes nothing when it runs again."""
        stmts = list(self.deferred_stmts) + list(extra)
        self.deferred_stmts.clear()
        self.pending_writes = 0
        for n, (qry, params) in enumerate(stmts):
            for attempt in range(DEADLOCK_RETRIES):
                try:
                    with self.conn.cursor() as cursor:
                        cursor.execute(qry, params)
                    self.conn.commit()
                    break
                except psycopg2.extensions.TransactionRollbackError as e:
                    self.conn.rollback()
                    if attempt == DEADLOCK_RETRIES - 1:
                        logger.error(f"Deadlock committing a deferred batch one statement at a "
                                     f"time: {len(stmts) - n} of {len(stmts)} statements lost: {e}")
                        raise
                    time.sleep(DEADLOCK_BACKOFF * (attempt + 1) * (0.5 + random.random()))
                except Exception:
                    self.conn.rollback()
                    logger.error(f"Committing a deferred batch one statement at a time failed: "
                                 f"{len(stmts) - n} of {len(stmts)} statements lost")
                    raise
        self.singly_batches += 1
        self.singly_stmts += len(stmts)
        return len(stmts)

    def put_all(self, name):
        # Closing a connection with an open transaction rolls it back, so
        # anything deferred has to land first
        self.commit_all()
        self.put_conn(self.pool, close=True)
        self.put_conn(self.pool, close=True, itr=True)


class PooledCache(AbstractCache):
    # per-instance once _array_cast fills it; None here so an instance made
    # without __init__ still works, and so it is never shared between tables
    _col_types = None

    # Rows buffered for the next multi-row upsert, {key: (column names,
    # values)}. Keyed by primary key, so a record written twice before the
    # batch lands folds to its last version rather than reaching postgres as
    # two conflicting rows in one statement, which is an error rather than an
    # upsert. Class-level default so partially-built instances (tests
    # construct via object.__new__) work; rebound before first use, never
    # mutated in place while empty.
    _batch = {}

    # latest() is the only query that reads insert_time in an order, and it is
    # only ever asked of the data caches (update_manager.harvest,
    # checkDataUpdates, populate-timestamps). Everywhere else the index cost
    # 11-21% of a load's WAL and about as much disk as the primary key, to
    # serve nothing -- see drop_time_index().
    TIME_INDEX = False

    def __init__(self, config):
        self.config = config
        self.name = config["name"] + "_" + config["tabletype"]
        self.conn = None
        self.iterating_conn = None
        self._cols = None
        self._batch = {}
        self.pools = PoolManager.get_instance()

        if config["host"]:
            # TCP/IP
            pname = f"{config['host']}:{config['port']}/{config['dbname']}"
            self.pool_name = pname
            self.pools.make_pool(
                pname,
                host=self.config["host"],
                port=self.config["port"],
                user=self.config["user"],
                password=self.config["password"],
                dbname=self.config["dbname"],
            )
        else:
            # local socket
            pname = "localsocket"
            self.pool_name = pname
            self.pools.make_pool(pname, user=self.config["user"], dbname=self.config["dbname"])

        # Test that our table exists
        qry = "SELECT 1 FROM pg_tables WHERE tablename = %s"
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, (self.name,))
            res = cursor.fetchone()
            if res is None:
                # No such table, build it.
                logger.info(f"Making cache table {self.name}")
                self._make_table()

    def shutdown(self):
        # Close our connections
        self.pools.put_all(self.pool_name)
        self.conn = None
        self.iterating_conn = None

    def defer_commits(self, every=100, batch=0):
        """Stop committing inside every set(). Committing per write cost an
        fsync per write -- for merge, ~5 per record per worker.

        `every` is how many writes may accumulate before the cache commits
        itself; the counting is done here so callers don't each reimplement
        it. The commit happens in checkpoint(), not in set(), so it always
        lands on a boundary the caller chose: a unit of work spanning
        several writes is never left half-committed. Call checkpoint() at the end of
        each unit -- for most callers that is once per loop iteration.

        Deferral is process-wide, not per-cache, because every cache shares
        one write connection -- see PoolManager.deferring. Nothing commits
        on its own without checkpoint(), so pair this with resume_commits()
        or flush() when the loop ends.

        Expects parallel workers to write disjoint keys. Merge and export
        qualify: each worker owns a slice of YUIDs, and every write a merged
        record makes is keyed by that record's YUID
        (process/phases/merge.make_claim_member is what keeps it true). Reconcile does not --
        collect() stores shared external authority records, so every worker
        upserts the same rows, and holding those locks across a batch made
        two workers wait on each other until postgres killed one with
        `deadlock detected`. If workers can write the same key, commit per
        write so each lock lives microseconds.

        A deadlock in a deferred batch is recovered from rather than lost:
        the batch is replayed (PoolManager.replay_deferred), and if it
        deadlocks again its writes are committed one statement at a time
        (PoolManager.commit_singly; logged, and counted when commits
        resume). It still means two workers are writing the same rows, so
        treat one as a bug in the partitioning, or duplicates in the input,
        rather than as normal contention.

        `every` also bounds memory: the records in the current batch are held
        until it commits, so they can be replayed.

        `batch` is how many records go into one multi-row upsert; 0 keeps one
        statement per record. Deferring already removed the fsync per write,
        which leaves the round trip and the per-statement parse -- at
        batch=25 that is 25 records per round trip instead of 25 round trips.
        It costs nothing in memory: the deferred statements already hold every
        record until the commit, so the buffer is the same records, earlier.

        Batching only applies while deferring, and deferring already requires
        workers to write disjoint keys, which is what makes it safe: rows are
        emitted in key order (the same reason merge_refs sorts) so two workers
        cannot take row locks in opposite orders, and a key written twice
        before the batch lands folds to its last version."""
        self.pools.deferring = True
        self.pools.commit_every = int(every)
        self.pools.batch_rows = int(batch)
        # a batch has to live in a transaction the caller controls
        self.pools.set_autocommit(False)

    def resume_commits(self):
        """Land anything outstanding and go back to committing per set()."""
        self.flush()
        if self.pools.singly_batches:
            logger.warning(f"{self.pools.singly_batches:,} deadlocked batch(es) were committed one "
                           f"write at a time ({self.pools.singly_stmts:,} writes); none were lost, "
                           f"but parallel workers wrote the same keys")
            self.pools.singly_batches = self.pools.singly_stmts = 0
        self.pools.deferring = False
        self.pools.commit_every = 0
        self.pools.batch_rows = 0
        self.pools.set_autocommit(True)

    def checkpoint(self):
        """Mark the end of a unit of work: commit if enough writes have
        accumulated since the last one. No-op when not deferring."""
        if not self.pools.deferring:
            return
        if self.pools.commit_every and self.pools.pending_total() >= self.pools.commit_every:
            self.flush()

    def flush(self):
        """Commit outstanding writes on the shared write connection. Safe to
        call when nothing is deferred (an empty commit is a no-op)."""
        if not usable(self.conn):
            self.conn = self.pools.get_conn(self.pool_name)
        self.pools.commit_all()

    def _cursor(self, internal=True, iter=False, size=0):
        # Ensure cursor is managed server-side otherwise select * from table
        # will return EVERYTHING into python (without a manual LIMIT/OFFSET)
        # Get a connection from the pool

        # A connection another cache on the pool closed (put_all: the end of
        # merge_slice closes every connection on "localsocket", and an
        # update's worker calls merge_slice once a source) is taken again
        # from the pool, which reconnects
        if iter and not usable(self.iterating_conn):
            self.iterating_conn = self.pools.get_conn(self.pool_name, itr=True)
        elif iter is False and not usable(self.conn):
            self.conn = self.pools.get_conn(self.pool_name, itr=False)
        if iter:
            conn = self.iterating_conn
        else:
            conn = self.conn
        if internal:
            # ensure uniqueness across multiple instances of the code
            name = f"server_cursor_{self.name}_{time.time()}".replace(".", "_")
            cursor = conn.cursor(name=name, cursor_factory=RealDictCursor)
            if not size:
                size = self.config["cursor_size"]
            cursor.itersize = size
        else:
            # Need this for creating the tables/indexes
            cursor = conn.cursor(cursor_factory=RealDictCursor)
        return cursor

    # --- pgcache ---

    def _make_table(self):
        qry = f"""CREATE TABLE public.{self.name} (
            {self.pk_defn}
            insert_time timestamp without time zone,
            record_time timestamp without time zone,
            refresh_time timestamp without time zone,
            valid boolean,
            change VARCHAR,
            data jsonb NOT NULL);"""

        # Enable iteration based on insert_time
        idxQry = f"""CREATE INDEX {self.name}_time_idx ON {self.name} ( insert_time  DESC NULLS LAST )"""

        with self._cursor(internal=False) as cursor:
            try:
                cursor.execute(qry)
                if self.TIME_INDEX:
                    cursor.execute(idxQry)
                self.conn.commit()
            except Exception as e:
                logger.error(f"Make table failed: {e}")
                self.conn.rollback()

    def len(self):
        self._read_barrier()
        qry = f"SELECT COUNT(*) FROM {self.name}"
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry)
            res = cursor.fetchone()
        self.end_read()
        return res["count"]

    def metadata(self, key, field="insert_time", _key_type=None):
        if _key_type is None:
            _key_type = self.key
        if _key_type == "yuid" and len(key) != 36:
            logger.warning(f"{self.name} has UUIDs as keys")
            return None
        if not field in ["insert_time", "record_time", "refresh_time", "valid", "change"]:
            raise ValueError(f"Unknown metadata field in cache: {field}")
        self._read_barrier()
        qry = f"SELECT {field} FROM {self.name} WHERE {_key_type} = %s"
        params = (key,)
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, params)
            rows = cursor.fetchone()
        return rows

    def metadata_multi(self, keys, field="insert_time", _key_type=None):
        """One metadata field of several records in one query, as get_multi
        reads the records: {key: value}, missing keys left out."""
        if _key_type is None:
            _key_type = self.key
        if field not in METADATA_FIELDS:
            raise ValueError(f"Unknown metadata field in cache: {field}")
        keys = [k for k in keys if not (_key_type == "yuid" and len(k) != 36)]
        if not keys:
            return {}
        self._read_barrier()
        cast = self._array_cast(_key_type)
        qry = f"SELECT {_key_type}, {field} FROM {self.name} WHERE {_key_type} = ANY(%s{cast})"
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, (keys,))
            return {str(row[_key_type]): row[field] for row in cursor.fetchall()}

    def set_metadata(self, key, field, value, _key_type=None):
        if _key_type is None:
            _key_type = self.key
        if _key_type == "yuid" and len(key) != 36:
            logger.warning(f"{self.name} has UUIDs as keys")
            return None
        if not field in ["record_time", "refresh_time", "valid", "change"]:
            raise ValueError(f"Attempt to set unsettable metadata field in cache: {field}")
        # ahead of the UPDATE: a row still in the buffer would not be seen by
        # it, and would then land without the field this call set
        self._read_barrier()
        qry = f"UPDATE {self.name} SET {field} = %s WHERE {_key_type} = %s"
        params = (value, key)
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, params)
            self.pools.commit_all()

    def end_read(self):
        """End a transaction that a read left open.

        Reads share the write connection, and psycopg2 opens a transaction for
        the first statement whether or not anything is written -- a SELECT
        never commits, so the transaction stays open until something else does.
        This is not new with defer_commits(): the read methods have never
        closed their transaction.

        What that costs is the ACCESS SHARE lock the read took, which blocks
        DDL on those tables -- measured: with one read transaction left open,
        CLUSTER (rewrite()) and TRUNCATE (clear()) both fail with
        LockNotAvailable, while VACUUM and ANALYZE go through untouched. It
        does NOT hold back the vacuum horizon: in READ COMMITTED the snapshot
        is released at the end of each statement, so backend_xmin is already
        NULL while the session sits idle in transaction.

        Inside a write loop it doesn't matter, because the transaction is
        bounded by the next checkpoint()/flush(). It matters when a read is
        followed by a long pause -- a harvest crawl, a monitoring script
        between polls -- which is why latest(), len() and len_estimate() call
        this and the per-record reads don't: a ROLLBACK is a round trip, and
        get()/metadata()/has_item() run millions of times per build.

        No-op while a deferred batch is outstanding: that transaction belongs
        to the writes and rolling it back would discard them.

        Also a no-op in autocommit, which is now the default for the write
        connection (see PoolManager.set_autocommit): a read there does not
        leave a transaction behind, so there is nothing to end. The method
        stays because deferring still turns autocommit off."""
        if self.conn is None:
            return
        if self.conn.autocommit:
            return
        if self.pools.pending_writes:
            return
        self.conn.rollback()

    def latest(self):
        # max() reads one entry off the insert_time index. The obvious
        # spelling, ORDER BY insert_time DESC LIMIT 1, could not: DESC implies
        # NULLS FIRST while the index is built NULLS LAST, so the pathkeys
        # don't match and postgres scanned and sorted the whole table instead
        # -- 42ms and 14798 buffers against 0.009ms and 4, measured on 2M rows.
        qry = f"SELECT max(insert_time) AS insert_time FROM {self.name}"
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry)
            res = cursor.fetchone()
        # max() of no rows is a row containing NULL, where ORDER BY ... LIMIT 1
        # returned no row at all; callers test for the sentinel (see
        # checkDataUpdates.py), so it still has to come back for an empty table
        # harvest() and the monitoring scripts read this and then go away for
        # a while -- a crawl, a sleep -- so don't leave a snapshot open
        self.end_read()
        if res and res["insert_time"] is not None:
            return res["insert_time"].isoformat()
        else:
            return "0000-01-01T00:00:00"

    def len_estimate(self):
        qry = f"SELECT (reltuples/relpages) * (pg_relation_size('{self.name}') \
        / (current_setting('block_size')::integer)) AS count FROM pg_class WHERE relname='{self.name}';"
        with self._cursor(internal=False) as cursor:
            try:
                cursor.execute(qry)
                res = cursor.fetchone()
            except:
                self.conn.rollback()
                res = {"count": 0}
        self.end_read()
        return int(res["count"])

    def _select_list(self, raw=False):
        """Column list for a full-row SELECT.

        With raw=True the data column comes back as the JSON text postgres
        already stores, instead of psycopg2 parsing the jsonb into python
        objects. A caller that only wants to write the document out (export)
        shouldn't pay for a parse and then a re-serialise of the same bytes;
        one that needs to work on the record json.loads() it itself.

        SELECT * can't express this -- there's no way to exclude a column --
        so raw needs the real column list, read once per table."""
        if not raw:
            return "*"
        if self._cols is None:
            qry = """SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = %s
                ORDER BY ordinal_position"""
            with self._cursor(internal=False) as cursor:
                cursor.execute(qry, (self.name,))
                self._cols = [r["column_name"] for r in cursor.fetchall()]
        if not self._cols:
            # __init__ creates the table if it's absent, so this shouldn't
            # happen; fail loudly rather than silently handing back parsed
            # data to a caller that is about to json.loads() it
            raise ValueError(f"Could not read columns of {self.name} for a raw select")
        return ", ".join("data::text AS data" if c == "data" else c for c in self._cols)

    def _array_cast(self, column):
        """`::uuid[]` when `column` is a uuid, `''` when it is text.

        `col = %s` works on a uuid column because postgres resolves a single
        unknown literal to the column's type. `col = ANY(%s)` does not:
        psycopg2 sends a text[], and there is no `uuid = text` operator --
        `operator does not exist: uuid = text`. Casting the *parameter*
        rather than the column is what keeps the index usable; `col::text =
        ANY(...)` would answer correctly and scan the table to do it.

        Read once per column per cache and remembered, like _cols."""
        # lazily, not in __init__: instances are also built with
        # object.__new__ (the tests, and _named_cache) and would not get it
        if self._col_types is None:
            self._col_types = {}
        if column not in self._col_types:
            qry = """SELECT data_type FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = %s
                  AND column_name = %s"""
            typ = None
            try:
                with self._cursor(internal=False) as cursor:
                    cursor.execute(qry, (self.name, column))
                    row = cursor.fetchone()
                    typ = row["data_type"] if row else None
            except Exception as e:
                logger.error(f"could not read type of {self.name}.{column}: {e}")
            self._col_types[column] = typ
        typ = self._col_types[column]
        # only the types these tables actually key on; anything else is left
        # uncast rather than guessed at
        return "::uuid[]" if typ == "uuid" else ""

    def get(self, key, _key_type=None, raw=False):
        # Get a record either by YUID or internal identifier,
        if _key_type is None:
            _key_type = self.key
        if _key_type == "yuid" and len(key) != 36:
            logger.warning(f"{self.name} has UUIDs as keys")
            return None

        self._read_barrier()
        qry = f"SELECT {self._select_list(raw)} FROM {self.name} WHERE {_key_type} = %s"
        params = (key,)
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, params)
            rows = cursor.fetchone()
        if rows:
            rows["source"] = self.config["name"]
        return rows

    def get_multi(self, keys, _key_type=None, raw=False):
        """Fetch several records in one query. {key: row} with missing keys
        left out. Saves a round trip wherever a caller probes more than one
        form of an identifier."""
        if _key_type is None:
            _key_type = self.key
        keys = [k for k in keys if not (_key_type == "yuid" and len(k) != 36)]
        if not keys:
            return {}
        self._read_barrier()
        # same cast, and for the same reason, as has_multi
        cast = self._array_cast(_key_type)
        qry = (f"SELECT {self._select_list(raw)} FROM {self.name} "
               f"WHERE {_key_type} = ANY(%s{cast})")
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, (keys,))
            rows = cursor.fetchall()
        out = {}
        for row in rows:
            row["source"] = self.config["name"]
            out[str(row[_key_type])] = row
        return out

    def get_fresh(self, key, since=None, raw=False, _key_type=None):
        """Fetch a record only if it is at least as new as `since`.

        Collapses the has_item() + metadata() + get() sequence callers were
        writing by hand -- presence, freshness and the payload -- into one
        round trip. Returns None when the row is absent or older than
        `since`; since=None means any cached row will do.

        Pair with raw=True to write a cached document straight out without
        parsing it."""
        if _key_type is None:
            _key_type = self.key
        if _key_type == "yuid" and len(key) != 36:
            logger.warning(f"{self.name} has UUIDs as keys")
            return None

        self._read_barrier()
        cols = self._select_list(raw)
        if since is None:
            qry = f"SELECT {cols} FROM {self.name} WHERE {_key_type} = %s"
            params = (key,)
        else:
            qry = f"SELECT {cols} FROM {self.name} WHERE {_key_type} = %s AND insert_time >= %s"
            params = (key, since)
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, params)
            rows = cursor.fetchone()
        if rows:
            rows["source"] = self.config["name"]
        return rows

    def get_like(self, key, _key_type=None):
        # Get a record either by YUID or internal identifier,
        if _key_type is None:
            _key_type = self.key
        if _key_type == "yuid" and len(key) != 36:
            logger.warning(f"{self.name} has UUIDs as keys")
            return None

        # ORDER BY in case we have multiple copies from different times:
        # we want the most recent (the comment promised this but the query
        # had no ORDER BY, so postgres returned an arbitrary matching row)
        self._read_barrier()
        qry = f"SELECT * FROM {self.name} WHERE {_key_type} LIKE %s ORDER BY insert_time DESC"
        params = (key + "%",)
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, params)
            rows = cursor.fetchone()
        if rows:
            rows["source"] = self.config["name"]
        return rows

    def list(self, timestamp=None):

        raise NotImplementedError("list is not implemented for PostgresCache")

        # List records changed since timestamp
        # cast timestamp into datetime it not already
        # FIXME: This should really be an iterator that pages through
        if timestamp is None:
            qry = f"SELECT {self.key} FROM {self.name}"
            params = []
        else:
            qry = f"SELECT {self.key} FROM {self.name} WHERE insert_time >= %s"
            params = (timestamp,)
        with self._cursor() as cursor:
            cursor.execute(qry, params)
            rows = cursor.fetchall()
        return [x[self.key] for x in rows]

    def _slice_predicate(self, mySlice, maxSlice):
        """WHERE clause partitioning the table into maxSlice disjoint parts.

        row_number() OVER (ORDER BY key) made every one of the N workers sort
        the entire table just to find its 1/N of it. Hashing the key gives
        the same partition in every worker with no window and no sort, and
        leaves a predicate postgres can parallel-scan.

        hashtext() is internal to postgres rather than a documented API, but
        it only has to agree between workers running against one server at
        one time, which it does.

        The mask matters: postgres % takes the sign of its left operand, so
        without it every row with a negative hash -- about half the table --
        would match no slice at all and never be processed."""
        mySlice = int(mySlice)
        maxSlice = int(maxSlice)
        if mySlice >= maxSlice:
            raise ValueError(f"{mySlice} cannot be > {maxSlice}")
        return f"(hashtext({self.key}::text) & 2147483647) % {maxSlice} = {mySlice}"

    # NOTE: none of the iter_records* methods set the "source" key that
    # get() adds, so rows from an iterator and rows from a per-key fetch are
    # not quite the same shape. Callers that need it (merger.py's
    # `prefetched`, reconcile_slice) set it themselves; changing it here would add a key
    # to every existing iterator caller's rows.
    def iter_records_slice(self, mySlice=0, maxSlice=10, raw=False):
        self._read_barrier()
        qry = (f"SELECT {self._select_list(raw)} FROM {self.name} "
               f"WHERE {self._slice_predicate(mySlice, maxSlice)}")
        with self._cursor(iter=True) as cursor:
            cursor.execute(qry)
            for res in cursor:
                yield res

    def iter_keys_with_type(self, mySlice=-1, maxSlice=-1):
        """`AbstractCache.iter_keys_with_type` as two columns: the key and
        ``data->>'type'``. Postgres still reads each record's jsonb, which is
        mostly stored out of line, to find the type, but none of it is sent
        or parsed: on databox_dev's ypm recordcache (2.7M records) every
        key and type in 47 s from one process, where reading the records
        whole took the portal's ten workers minutes."""
        self._read_barrier()
        where = (f" WHERE {self._slice_predicate(mySlice, maxSlice)}"
                 if int(maxSlice) > 1 else "")
        qry = f"SELECT {self.key}, data->>'type' AS type FROM {self.name}{where}"
        with self._cursor(iter=True, size=50000) as cursor:
            cursor.execute(qry)
            for res in cursor:
                yield res[self.key], res["type"]

    def iter_keys_slice(self, mySlice=0, maxSlice=10):
        self._read_barrier()
        qry = f"SELECT {self.key} FROM {self.name} WHERE {self._slice_predicate(mySlice, maxSlice)}"
        with self._cursor(iter=True, size=50000) as cursor:
            cursor.execute(qry)
            for res in cursor:
                yield res[self.key]

    def iter_keys_slice_mem(self, mySlice=0, maxSlice=10):
        # DON'T use row_number() as it's freaking slow
        if mySlice >= maxSlice:
            raise ValueError(f"{mySlice} cannot be > {maxSlice}")

        qry = f"""SELECT {self.key} FROM {self.name} ORDER BY {self.key} ASC"""
        ct = 0
        with self._cursor(iter=True, size=50000) as cursor:
            cursor.execute(qry)
            for res in cursor:
                if (ct % maxSlice) - mySlice == 0:
                    yield res[self.key]
                ct += 1

    def iter_keys_since(self, timestamp=None):
        if timestamp is None:
            qry = f"SELECT {self.key} FROM {self.name} ORDER BY insert_time DESC"
            params = []
        else:
            qry = f"SELECT {self.key} FROM {self.name} WHERE record_time >= %s ORDER BY insert_time DESC"
            params = (timestamp,)
        with self._cursor(iter=True, size=50000) as cursor:
            cursor.execute(qry, params)
            for res in cursor:
                yield res[self.key]

    def iter_records_since(self, timestamp=None):
        if timestamp is None:
            qry = f"SELECT * FROM {self.name} ORDER BY insert_time DESC"
            params = []
        else:
            qry = f"SELECT * FROM {self.name} WHERE record_time >= %s ORDER BY insert_time DESC"
            params = (timestamp,)
        with self._cursor(iter=True) as cursor:
            cursor.execute(qry, params)
            for res in cursor:
                yield res

    def iter_records(self, raw=False):
        self._read_barrier()
        qry = f"SELECT {self._select_list(raw)} FROM {self.name}"
        with self._cursor(iter=True) as cursor:
            cursor.execute(qry)
            for res in cursor:
                yield res

    def iter_keys(self):
        self._read_barrier()
        qry = f"SELECT {self.key} FROM {self.name}"
        with self._cursor(iter=True) as cursor:
            cursor.execute(qry)
            for res in cursor:
                yield res[self.key]

    def iter_records_type(self, t):
        # allow query for records by top level type value
        # CREATE INDEX merged_type_idx ON merged_merged_record_cache USING BTREE ((data->'type'));
        # is important!

        # the type is a value (from a web form too): bound, never pasted in
        params = None
        if t == "Concept":
            qry = f"SELECT * FROM {self.name} WHERE data->>'type' IN ('Type', 'Currency', 'Language', 'Material', 'MeasurementUnit')"
        else:
            qry = f"SELECT * FROM {self.name} WHERE data->'type' = %s::jsonb"
            params = (ujson.dumps(t),)
        with self._cursor(iter=True) as cursor:
            cursor.execute(qry, params)
            for res in cursor:
                yield res

    def iter_keys_type_slice(self, t, mySlice=0, maxSlice=10):
        # DON'T use row_number() as it's freaking slow
        if mySlice >= maxSlice:
            raise ValueError(f"{mySlice} cannot be > {maxSlice}")

        # ORDER BY is required: slicing by row position over an unordered
        # result set gives each parallel worker a different view of "row N"
        # (synchronized seq scans start at arbitrary heap offsets), so
        # records get double-processed by some workers and skipped by others
        # the type is a value (from a web form too): bound, never pasted in
        params = None
        if t == "Concept":
            qry = f"SELECT * FROM {self.name} WHERE data->>'type' IN ('Type', 'Currency', 'Language', 'Material', 'MeasurementUnit') ORDER BY {self.key} ASC"
        else:
            qry = f"SELECT * FROM {self.name} WHERE data->'type' = %s::jsonb ORDER BY {self.key} ASC"
            params = (ujson.dumps(t),)
        ct = 0
        with self._cursor(iter=True, size=50000) as cursor:
            cursor.execute(qry, params)
            for res in cursor:
                if (ct % maxSlice) - mySlice == 0:
                    yield res[self.key]
                ct += 1

    def iter_keys_type(self, t):
        # allow query for records by top level type value
        # CREATE INDEX merged_type_idx ON merged_merged_record_cache USING BTREE ((data->'type'));
        # is important!

        # the type is a value (from a web form too): bound, never pasted in
        params = None
        if t == "Concept":
            qry = f"SELECT {self.key} FROM {self.name} WHERE data->>'type' IN ('Type', 'Currency', 'Language', 'Material', 'MeasurementUnit')"
        else:
            qry = f"SELECT {self.key} FROM {self.name} WHERE data->'type' = %s::jsonb"
            params = (ujson.dumps(t),)
        with self._cursor(iter=True) as cursor:
            cursor.execute(qry, params)
            for res in cursor:
                yield res[self.key]

    def _buffer(self, key, qps, qvs):
        """Hold one row for the next multi-row upsert.

        Folding by primary key is not an optimisation: two rows for one key in
        a single ON CONFLICT statement fails with "cannot affect row a second
        time", so the same key written twice in a batch has to collapse to its
        last version -- which is also what the unbatched path did."""
        batch = self._batch
        if not batch:
            # rebind rather than mutate: the class-level default must stay
            # empty for instances that never buffer
            batch = self._batch = {}
        batch[key] = (qps, qvs)
        self.pools.register_pending(self)
        if len(batch) >= self.pools.batch_rows:
            self._emit_batch()

    def _emit_batch(self):
        """Send the buffered rows as one upsert per column-set.

        Sorted by key, for the reason merge_refs sorts: ON CONFLICT takes a
        row lock per conflicting row in the order the VALUES list gives them,
        so two transactions whose batches overlap in opposite orders deadlock.
        A global order makes a cycle impossible. Deferring already expects
        workers to write disjoint keys, so this is insurance rather than the
        load-bearing part.

        A plain execute() with repeated placeholder groups, not
        execute_values(): it keeps the deferred statement a (query, params)
        pair like every other one, so the deadlock replay in _upsert needs no
        special case."""
        if not self._batch:
            return
        batch, self._batch = self._batch, {}
        groups = {}
        for key in sorted(batch):
            (qps, qvs) = batch[key]
            groups.setdefault(qps, []).append(qvs)
        for qps, rows in groups.items():
            qpstr = ",".join(qps)
            group = "(" + ",".join(["%s"] * len(qps)) + ")"
            setstr = ",".join(f"{qn} = EXCLUDED.{qn}" for qn in qps)
            qry = (f"INSERT INTO {self.name} ({qpstr}) VALUES "
                   + ",".join([group] * len(rows))
                   + f" ON CONFLICT ({self.key}) DO UPDATE SET {setstr}")
            flat = tuple(v for row in rows for v in row)
            self._upsert(qry, flat, rows=len(rows))

    def _read_barrier(self):
        """Land buffered rows before a read.

        Without batching, a deferred write has still been executed, so it is
        visible to a later read on the same connection even before the commit.
        Buffering would silently change that, so a read lands whatever this
        cache is holding first. No-op -- one empty-dict test -- for every
        cache that is only read from, which is all of them in merge and
        export."""
        if self._batch:
            self._emit_batch()

    def _upsert(self, qry, params, identifier=None, yuid=None, rows=1):
        """Run one upsert, surviving the transient deadlocks that parallel
        workers touching the same row produce.

        Postgres aborts the whole transaction when it picks one as a deadlock
        victim, not just the statement that lost. Committing per write made
        that a non-event -- there was nothing else in the transaction -- but
        while deferring it takes every write since the last commit with it.
        So the batch is replayed before the losing statement is retried;
        deferred statements are all upserts, so replaying one that had
        already landed changes nothing."""
        replay = False
        for attempt in range(DEADLOCK_RETRIES):
            try:
                if replay:
                    self.pools.replay_deferred()
                    replay = False
                with self._cursor(internal=False) as cursor:
                    cursor.execute(qry, params)
                if self.pools.deferring:
                    self.pools.record_deferred(qry, params, rows=rows)
                elif not self.conn.autocommit:
                    # in autocommit the statement above already landed, and
                    # sending COMMIT would be a second round trip doing
                    # nothing -- which is the point of set_autocommit()
                    self.conn.commit()
                return
            except psycopg2.extensions.TransactionRollbackError as e:
                # NB: the shared base of DeadlockDetected (40P01) and
                # SerializationFailure (40001). errors.TransactionRollback
                # is a *sibling* of those, not a parent, so catching it
                # instead silently catches nothing.
                # Deadlock or serialization failure: postgres picked this
                # transaction as the victim, which happens when parallel
                # workers upsert the same rows. Transient by definition --
                # the statement just needs running again.
                self.conn.rollback()
                if self.pools.deferring and attempt >= DEFERRED_REPLAYS - 1:
                    # the batch deadlocked again: commit it, and this write,
                    # a statement at a time rather than lose it
                    n = self.pools.commit_singly(extra=[(qry, params)])
                    logger.warning(f"Deadlock in {self.name} while deferring "
                                   f"({identifier or 'a batch'}): committed its {n} writes one "
                                   f"at a time instead. Workers are writing the same keys -- "
                                   f"see defer_commits()")
                    return
                if self.pools.deferring:
                    # the rollback threw the batch away; put it back before
                    # retrying, otherwise the retry succeeds into a hole
                    replay = True
                if attempt == DEADLOCK_RETRIES - 1:
                    if self.pools.deferring:
                        logger.error(f"Deadlock in {self.name} while deferring, and "
                              f"{len(self.pools.deferred_stmts)} replayed writes "
                              f"could not land either. Deferral expects workers "
                              f"to write disjoint keys -- see defer_commits().")
                    logger.error(f"Failed to upsert {identifier}/{yuid} in "
                          f"{self.name} after {DEADLOCK_RETRIES} "
                          f"attempts: {e}")
                    self.pools.deferred_stmts.clear()
                    self.pools.pending_writes = 0
                    raise
                # jittered so two victims don't collide again in step
                time.sleep(DEADLOCK_BACKOFF * (attempt + 1) * (0.5 + random.random()))
            except Exception as e:
                # A swallowed failure here silently loses the write; log
                # and re-raise so the caller/build sees it
                logger.error(f"Failed to upsert {identifier}/{yuid} in {self.name}: {e}")
                self.conn.rollback()
                if self.pools.deferring:
                    logger.warning(f"... discarding {len(self.pools.deferred_stmts)} "
                          f"writes since the last flush()")
                    self.pools.deferred_stmts.clear()
                    self.pools.pending_writes = 0
                raise

    def set(
        self,
        data,
        identifier=None,
        yuid=None,
        format=None,
        valid=None,
        record_time=None,
        refresh_time=None,
        change=None,
    ):
        yuid, insert_time, record_time, refresh_time, format = self._prepare_write_params(
            data, identifier, yuid, format, record_time, refresh_time)
        jdata = Json(data, dumps=_dumps)

        qnames = ["data", "identifier", "yuid", "insert_time", "record_time", "refresh_time", "valid", "change"]
        qvals = (jdata, identifier, yuid, insert_time, record_time, refresh_time, valid, change)
        qd = dict(zip(qnames, qvals))
        qps = [qn for qn in qnames if qd[qn] is not None]
        qvs = tuple([qv for qv in qvals if qv is not None])
        pholders = ",".join(["%s"] * len(qps))
        qpstr = ",".join(qps)

        if self.config["overwrite"]:
            if self.pools.deferring and self.pools.batch_rows:
                # One statement per record is the round trip this is here to
                # remove -- see defer_commits(batch=N). Falls through to the
                # single-row form for a row carrying no primary key, which
                # cannot be folded and so cannot be batched.
                bkey = qd[self.key]
                if bkey is not None:
                    self._buffer(bkey, tuple(qps), qvs)
                    return
            # `SET col = EXCLUDED.col`, not a second copy of the parameter
            # list. The obvious spelling -- `SET (cols) = (%s,...)` with qvs
            # passed twice -- makes every write cost two of everything:
            # psycopg2's Json adapter re-runs dumps() on each adaptation
            # (getquoted() does no caching), so the document was serialised
            # twice here, sent twice over the socket, and parsed into jsonb
            # twice by postgres -- for every record in every phase, and
            # doubling the WAL those writes generate. EXCLUDED names the row
            # the INSERT already proposed, so the payload crosses once.
            setstr = ",".join(f"{qn} = EXCLUDED.{qn}" for qn in qps)
            qry = (f"INSERT INTO {self.name} ({qpstr}) VALUES ({pholders}) "
                   f"ON CONFLICT ({self.key}) DO UPDATE SET {setstr}")
            self._upsert(qry, qvs, identifier, yuid)
            return

        # Not an overwrite cache: plain insert, duplicates expected.
        # The UniqueViolation below is survivable, but its rollback would take
        # the whole open transaction with it. Land anything deferred first so
        # one duplicate can't silently discard every record written since the
        # last flush(). Merge writes only to overwrite caches, so this costs
        # nothing there. This branch therefore never defers, and the insert
        # stays committed per statement.
        if self.pools.deferring:
            self.pools.commit_all()
        with self._cursor(internal=False) as cursor:
            try:
                qry = f"INSERT INTO {self.name} ({qpstr}) VALUES ({pholders})"
                cursor.execute(qry, qvs)
                self.conn.commit()
            except psycopg2.errors.UniqueViolation:
                # expected when re-inserting without overwrite; the row
                # is already present, keep it
                logger.warning(f"Duplicate key for {identifier}/{yuid} in {self.name}; keeping existing")
                self.conn.rollback()
            except Exception as e:
                # anything else (serialization failure, value too long,
                # deadlock) used to be silently dropped
                logger.error(f"Failed to insert {identifier}/{yuid} in {self.name}: {e}")
                self.conn.rollback()
                raise

    def delete(self, key, _key_type=None):
        if _key_type is None:
            _key_type = self.key
        # ahead of the DELETE, or a buffered write of this key would land
        # after it and resurrect the row
        self._read_barrier()
        qry = f"DELETE FROM {self.name} WHERE {_key_type} = %s"
        params = (key,)
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, params)
            self.pools.commit_all()

    def clear(self):
        # WARNING WARNING ... trash all the data in the cache
        # ahead of the TRUNCATE, so buffered rows are cleared too rather than
        # landing after it
        self._read_barrier()
        qry = f"TRUNCATE TABLE {self.name} RESTART IDENTITY"
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry)
            self.pools.commit_all()

    def has_item(self, key, _key_type=None, timestamp=None):
        self._read_barrier()
        if _key_type is None:
            _key_type = self.key
        if timestamp is None:
            qry = f"SELECT 1 FROM {self.name} WHERE {_key_type} = %s LIMIT 1"
            params = (key,)
        else:
            qry = f"SELECT 1 FROM {self.name} WHERE {_key_type} = %s AND record_time >= %s LIMIT 1"
            params = (key, timestamp)

        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, params)
            rows = cursor.fetchone()
        return bool(rows)

    def has_multi(self, keys, _key_type=None):
        """Which of `keys` this cache holds, as a set of the ones present.

        For the caller that would otherwise call has_item() in a loop --
        merge's claim_member() walks every internal member of a cluster to
        find the smallest one that still exists, and was paying a round trip
        per candidate for it. Missing keys are simply absent from the result,
        as in get_multi(), and no row is returned, so this stays cheap on a
        cluster whose members are large records."""
        if _key_type is None:
            _key_type = self.key
        keys = [k for k in keys if not (_key_type == "yuid" and len(k) != 36)]
        if not keys:
            return set()
        self._read_barrier()
        cast = self._array_cast(_key_type)
        qry = f"SELECT {_key_type} FROM {self.name} WHERE {_key_type} = ANY(%s{cast})"
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, (keys,))
            # str(): a uuid column comes back as uuid.UUID once psycopg2's
            # typecaster is registered, and callers compare against strings
            return {str(row[_key_type]) for row in cursor.fetchall()}

    def commit(self):
        # Normally a no-op: we commit after every write unless deferring
        self.flush()

    # --- backup (lux_pipeline.storage.backup) ---

    def _own_connection(self):
        """A connection of its own, outside the pool: a backup holds one
        transaction for the whole table, and a restore one that truncates."""
        c = self.config
        if c["host"]:
            return psycopg2.connect(host=c["host"], port=c["port"], user=c["user"],
                                    password=c["password"], dbname=c["dbname"])
        return psycopg2.connect(user=c["user"], dbname=c["dbname"])

    def backup(self, dest_dir, stem, progress=null_progress):
        """COPY the table out, gzipped (``pg-copy``)."""
        self._read_barrier()
        conn = self._own_connection()
        try:
            return pg_copy_out(conn, [self.name], dest_dir, stem, progress)
        finally:
            conn.close()

    def restore(self, src_dir, entry, progress=null_progress):
        """Replace the table's rows with a ``pg-copy`` backup, in one
        transaction (lux_pipeline.storage.backup.pg_load)."""
        self._read_barrier()
        conn = self._own_connection()
        try:
            return pg_copy_in(conn, [self.name], src_dir, entry, progress)
        finally:
            conn.close()

    def backup_size(self):
        conn = self._own_connection()
        try:
            return pg_size(conn, [self.name])
        finally:
            conn.close()

    def iter_items(self):
        """``(key, record)`` for every row, from one server-side cursor."""
        for rec in self.iter_records():
            yield str(rec[self.key]), rec

    def start_bulk(self):
        if self.iterating_conn is None:
            self.iterating_conn = self.pools.get_conn(self.pool_name, itr=True)
        self.bulk_cursor = self.iterating_conn.cursor(cursor_factory=RealDictCursor)

    def set_bulk(
        self,
        data,
        identifier=None,
        yuid=None,
        format=None,
        valid=None,
        record_time=None,
        refresh_time=None,
        change=None,
    ):
        data = Json(data, dumps=_dumps)
        insert_time = datetime.datetime.now()
        if record_time is None:
            record_time = insert_time
        if refresh_time is None:
            refresh_time = "9999-12-31T00:00:00Z"
        if format is None:
            format = "JSON-LD"

        qnames = ["data", "identifier", "yuid", "insert_time", "record_time", "refresh_time", "valid", "change"]
        qvals = (data, identifier, yuid, insert_time, record_time, refresh_time, valid, change)
        qd = dict(zip(qnames, qvals))
        qps = [qn for qn in qnames if qd[qn] is not None]
        qvs = tuple([qv for qv in qvals if qv is not None])
        pholders = ",".join(["%s"] * len(qps))
        qpstr = ",".join(qps)

        try:
            qry = f"INSERT INTO {self.name} ({qpstr}) VALUES ({pholders})"
            self.bulk_cursor.execute(qry, qvs)
        except:
            # Could be a psycopg2.errors.UniqueViolation if we're trying to insert without delete
            # BUT this will rollback the entire transaction so bail
            raise

    def end_bulk(self):
        self.iterating_conn.commit()
        self.bulk_cursor.close()
        self.bulk_cursor = None

    # VACUUM's index phase can use parallel workers (postgres 13+), and its
    # default 64MB of maintenance_work_mem makes it take repeated index passes
    # on a table of this size. Both are session-level, so they are set here
    # rather than left to whatever the server was configured with.
    MAINTENANCE_WORK_MEM = "1GB"
    MAINTENANCE_PARALLEL = 4

    @contextmanager
    def _maintenance(self):
        """Run one maintenance statement outside any transaction.

        VACUUM and CLUSTER need a transaction of their own, so the connection
        goes to autocommit first -- usually it is already there. Switching
        cannot happen inside a transaction, so anything deferred has to land
        before it, which is what the flush() below is for; without it the
        switch would take the open transaction with it and commit_all() would
        have cleared the replay buffer that could have put it back.

        Saves and restores `autocommit` directly rather than going through
        set_isolation_level: whether the legacy isolation_level getter reports
        autocommit as level 0 is a psycopg2 detail, and getting it wrong here
        would silently leave the shared connection in the other mode for the
        rest of the run."""
        self.flush()
        if not usable(self.conn):
            self.conn = self.pools.get_conn(self.pool_name)
        old_auto = self.conn.autocommit
        self.conn.autocommit = True
        try:
            with self._cursor(internal=False) as cursor:
                # Only read by maintenance statements, so it can be left set
                # on the connection rather than reset on the way out
                cursor.execute("SET maintenance_work_mem = %s", (self.MAINTENANCE_WORK_MEM,))
                yield cursor
        finally:
            # However this ends, hand the connection back in the mode it came
            # in. It is shared with every other cache in the process, so
            # leaving it in the wrong one makes defer_commits() a silent
            # no-op -- or silently reintroduces a COMMIT per write -- for the
            # rest of the run.
            self.conn.autocommit = old_auto

    def optimize(self, freeze=True, report=True):
        """VACUUM (ANALYZE, FREEZE) the table: what a load should end with.

        ANALYZE is the part that matters most -- until it runs the planner is
        working from whatever the table looked like before the load. FREEZE
        sets the visibility map, which lets index-only scans work and, more to
        the point, means autovacuum won't later have to read the whole table
        to freeze it at a moment of its own choosing.

        What this cannot do is give space back. VACUUM marks dead tuples
        reusable and leaves the file the size it grew to, so a reload that
        upserts every row leaves the table at twice the size it needs, and
        every iter_records_slice() scan then reads twice the pages. bloat()
        reports that and rewrite() is what fixes it."""
        if report:
            # before the VACUUM: it zeroes the dead tuple count
            logger.info(self.bloat_line())
        start = time.time()
        with self._maintenance() as cursor:
            opts = ["ANALYZE"]
            if freeze:
                opts.append("FREEZE")
            if self.MAINTENANCE_PARALLEL and self.conn.server_version >= 130000:
                # the index phase only; ANALYZE is single-threaded either way
                opts.append(f"PARALLEL {self.MAINTENANCE_PARALLEL}")
            cursor.execute(f"VACUUM ({', '.join(opts)}) {self.name}")
        if report:
            logger.info(f"vacuumed {self.name} in {time.time() - start:.0f}s")

    def bloat(self):
        """How much of the table is space that VACUUM will not give back.

        n_dead_tup is the honest number right after a load: one dead tuple per
        row that was upserted over. It is not reliable later, because VACUUM
        zeroes it while leaving every page allocated -- so it can read 0 on
        exactly the bloated table this is meant to find. pgstattuple_approx
        answers it properly and cheaply (it skips all-visible pages), but the
        extension isn't installed everywhere, so it is used when present and
        the tuple counts stand in when it isn't.

        Either way the counts are main-heap tuples, and for these tables the
        documents are nearly all of the size (orcid: 100GB of TOAST behind a
        9GB heap), so treat a dead tuple count as a signal that a rewrite is
        worth doing rather than as a measure of what it will return."""
        out = {"name": self.name, "live": 0, "dead": 0, "heap": 0, "indexes": 0,
               "toast": 0, "total": 0, "free_percent": None}
        with self._cursor(internal=False) as cursor:
            cursor.execute(
                "SELECT n_live_tup, n_dead_tup FROM pg_stat_user_tables WHERE relname = %s",
                (self.name,),
            )
            row = cursor.fetchone()
            if row is not None:
                out["live"] = row["n_live_tup"]
                out["dead"] = row["n_dead_tup"]
            cursor.execute(
                "SELECT pg_relation_size(%s) AS heap, pg_indexes_size(%s) AS indexes, "
                "pg_total_relation_size(%s) AS total",
                (self.name, self.name, self.name),
            )
            out.update(cursor.fetchone())
            # The documents live in the TOAST table, which is most of the size
            # here -- pg_relation_size counts only the main heap
            out["toast"] = out["total"] - out["heap"] - out["indexes"]
            cursor.execute("SELECT 1 FROM pg_extension WHERE extname = 'pgstattuple'")
            if cursor.fetchone() is not None:
                cursor.execute(
                    "SELECT approx_free_percent, dead_tuple_percent FROM pgstattuple_approx(%s)",
                    (self.name,),
                )
                row = cursor.fetchone()
                out["free_percent"] = float(row["approx_free_percent"]) + float(row["dead_tuple_percent"])
        return out

    def bloat_line(self):
        b = self.bloat()
        parts = [
            f"{b['name']}: {b['live']} live rows, {_fmt_bytes(b['total'])} "
            f"({_fmt_bytes(b['heap'])} heap + {_fmt_bytes(b['toast'])} documents "
            f"+ {_fmt_bytes(b['indexes'])} indexes)"
        ]
        if not b["live"] and b["total"]:
            # n_live_tup comes from the stats collector, so a table that has
            # never been analysed reads as empty however much it holds
            parts.append("no statistics -- ANALYZE has never run on it")
        if b["free_percent"] is not None:
            parts.append(f"{b['free_percent']:.0f}% of it dead or free")
        elif b["dead"]:
            parts.append(f"{b['dead']} dead rows "
                         f"({b['dead'] / max(b['live'] + b['dead'], 1) * 100:.0f}%)")
        if (b["free_percent"] or 0) > 30 or (b["dead"] and b["dead"] > b["live"] * 0.3):
            parts.append("rewrite() would return that space; VACUUM will not")
        return " | ".join(parts)

    def drop_time_index(self):
        """Drop the insert_time index from a cache that has no use for it.

        Nothing queries these tables in insert_time order -- latest() is the
        only such query and only the data caches are asked it -- while the
        index was costing 11-21% of the WAL of a load, and on
        wikidata_record_cache about as much disk as the primary key. Kept
        separate from optimize() because it is DDL: it changes the table
        rather than tidying it."""
        if self.TIME_INDEX:
            logger.warning(f"{self.name}: keeping its insert_time index, latest() uses it")
            return False
        idx = f"{self.name}_time_idx"
        with self._maintenance() as cursor:
            cursor.execute("SELECT pg_relation_size(to_regclass(%s)) AS size", (idx,))
            row = cursor.fetchone()
            if row["size"] is None:
                logger.warning(f"{self.name}: no insert_time index")
                return False
            cursor.execute(f"DROP INDEX IF EXISTS {idx}")
            logger.info(f"{self.name}: dropped {idx}, {_fmt_bytes(row['size'])} returned")
        return True

    def identifier_to_text(self):
        """Make the identifier column ``text`` where an older table has it
        as ``VARCHAR(n)``; True when it changed something.

        The width bought nothing -- Postgres stores, indexes and compares
        the two the same -- and cost records: a datacache took identifiers
        up to 256 characters and its recordcache only 120 (less the
        ``##qua`` suffix it adds), so one between the two loaded and then
        failed to store, one logged error per record. Going from varchar
        to text is binary-coercible, so the ALTER rewrites neither the
        table nor its indexes; it only holds an ACCESS EXCLUSIVE lock for
        the moment the catalogue changes."""
        with self._maintenance() as cursor:
            cursor.execute("""SELECT data_type, character_maximum_length AS width
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = %s
                  AND column_name = 'identifier'""", (self.name,))
            row = cursor.fetchone()
            if row is None or row["data_type"] != "character varying":
                return False
            cursor.execute(f"ALTER TABLE {self.name} ALTER COLUMN identifier TYPE text")
            logger.info(f"{self.name}: identifier VARCHAR({row['width']}) -> text")
        if getattr(self, "_col_types", None):
            self._col_types.pop("identifier", None)
        return True

    def _pk_index(self):
        qry = ("SELECT i.relname AS name FROM pg_index x "
               "JOIN pg_class i ON i.oid = x.indexrelid "
               "JOIN pg_class t ON t.oid = x.indrelid "
               "WHERE t.relname = %s AND x.indisprimary")
        with self._cursor(internal=False) as cursor:
            cursor.execute(qry, (self.name,))
            row = cursor.fetchone()
        return row["name"] if row else None

    def rewrite(self):
        """Rewrite the heap in primary key order, returning the space VACUUM
        can only mark reusable and rebuilding every index on the way.

        This is CLUSTER: it holds an ACCESS EXCLUSIVE lock for the duration --
        nothing can read the table while it runs -- and it needs as much free
        disk as the table and its indexes occupy. Hence a separate call rather
        than part of optimize(): it wants a maintenance window. pg_repack does
        the same job without the lock where that extension is available.

        Key order is the useful order: it is how get() looks rows up and what
        iter_keys_type_slice() / iter_keys_slice_mem() sort on. iter_records_slice() hashes the key
        instead so it gains nothing from the ordering -- but it scans the whole
        table, so it gets the full benefit of a smaller one."""
        idx = self._pk_index()
        if idx is None:
            raise ValueError(f"{self.name} has no primary key index to cluster on")
        before = self.bloat()
        logger.info(f"{before['name']}: rewriting {_fmt_bytes(before['total'])} on {idx} "
              f"(exclusive lock, needs that much free disk)")
        start = time.time()
        with self._maintenance() as cursor:
            cursor.execute(f"CLUSTER {self.name} USING {idx}")
            # CLUSTER leaves the statistics alone
            cursor.execute(f"ANALYZE {self.name}")
        after = self.bloat()
        logger.info(f"{_fmt_bytes(after['total'])} after {time.time() - start:.0f}s "
              f"({_fmt_bytes(before['total'] - after['total'])} returned)")


class DataCache(PooledCache):
    # YUID is informative, Identifier is PK, data is bespoke

    # the caches latest() is called on, so the one kind that keeps the index
    TIME_INDEX = True

    def __init__(self, config):
        self.pk_defn = """            yuid uuid,
            identifier TEXT PRIMARY KEY,"""
        self.key = "identifier"
        if not "tabletype" in config:
            config["tabletype"] = "data_cache"
        super().__init__(config)


class InternalRecordCache(PooledCache):
    # No YUID, Identifier is PK, data is LOD from units

    def __init__(self, config):
        self.pk_defn = """identifier TEXT PRIMARY KEY,"""
        self.key = "identifier"
        if not "tabletype" in config:
            config["tabletype"] = "record_cache"
        super().__init__(config)


class ExternalRecordCache(PooledCache):
    # YUID is informative, Identifier is PK, data is LOD mapped from External

    def __init__(self, config):
        self.pk_defn = """            yuid uuid,
        identifier TEXT PRIMARY KEY,"""
        self.key = "identifier"
        if not "tabletype" in config:
            config["tabletype"] = "ext_record_cache"
        super().__init__(config)


class MergedRecordCache(PooledCache):
    # YUID is PK, no Identifier, data is merged, re-identified LOD
    # Source is here just a naming convention to allow multiple merged caches

    def __init__(self, config):
        self.pk_defn = """            yuid uuid PRIMARY KEY,"""
        self.key = "yuid"
        if not "tabletype" in config:
            config["tabletype"] = "merged_record_cache"
        super().__init__(config)
