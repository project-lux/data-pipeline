"""Identity map on postgres: the live identity map.

It began as a drop-in for storage.idmap.redis.IdMap (legacy, unused) with
the same interface, and has grown get_cluster, dump_members,
dump_registry / record_presence, expire_yuids and backup.

The difference of substance: the reverse direction is not stored. A YUID's
members are the rows that carry it -- `SELECT uri FROM idmap WHERE yuid = $1`
-- so the forward pointer and the member set cannot disagree, and the union
that redis needs a fifty-retry WATCH/MULTI loop for is one UPDATE.

An LMDB read tier used to sit in front of this. It was removed after measuring
it: with shared_buffers sized for the machine, postgres serves the map's hot
indexes from RAM, and routing lookups onto a memory-mapped file the OS had to
fault in cost 7.5 minutes a slice on top of a 5.4 minute build. The tier and a
correctly configured buffer pool solve the same problem, and the buffer pool
wins. See docs/idmap-migration.md.

The connection is shared with the reference queues when the server already
defaults to synchronous_commit off -- see _refs_connection(). It is in
autocommit. Identity is low-volume
next to the record caches and has to be visible to the other workers
immediately, so it deliberately does not join their deferred batches; it also
means a lookup here never leaves a transaction open holding an ACCESS SHARE
lock.
"""

import datetime
import functools
import logging
import os
import random
import time
import uuid
from contextlib import contextmanager

import psycopg2
import psycopg2.errors
import psycopg2.extras

from lux_pipeline.log import LoopProgress
from lux_pipeline.progress import null_progress
from lux_pipeline.storage.backup import LineReader, copy_text, pg_copy_in, pg_copy_out, pg_load, pg_size
from lux_pipeline.storage.uricache import URICache

logger = logging.getLogger("lux_pipeline")


def _chunked(iterable, n):
    """Lists of up to `n` from any iterable, for the ``= ANY(%s)`` batches."""
    batch = []
    for x in iterable:
        batch.append(x)
        if len(batch) >= n:
            yield batch
            batch = []
    if batch:
        yield batch


def _fmt_bytes(n):
    """GB for the indexes this is really about, MB below that."""
    n = float(n or 0)
    return f"{n / 1e9:.1f}GB" if n >= 1e9 else f"{n / 1e6:.0f}MB"

# Two workers merging overlapping classes can be picked as a deadlock victim.
# Same treatment as the record caches: it is transient, so retry.
DEADLOCK_RETRIES = 5
DEADLOCK_BACKOFF = 0.05

# One connection per process per target, shared by every map store in this
# module. Each worker already opens two for the record caches (PoolManager);
# a connection per map on top of that would be five a worker, or 240 at 48
# workers against a max_connections of 200. Sharing is safe here because every
# statement these stores issue runs in autocommit -- there is no transaction to
# interleave -- and streaming iteration opens a connection of its own.
#
# Not thread-safe, which matches the pipeline: one thread per process.
_SHARED_CONNECTIONS = {}

# What the server's own synchronous_commit is, per target. Asked once per
# process: it is a server setting, not something that moves under us
# mid-build.
_SERVER_SYNC_COMMIT = {}
_SHARE_NOTED = set()


def _connect_kwargs(config, configs):
    """Where to find postgres.

    Deliberately not from the map record's ``host``/``port``: those were
    for maps kept in Redis (legacy), and an old record that still has them
    would point here at Redis' port. The cache defaults are the postgres the pipeline already
    talks to: the "default"/"cache" record, which Config fills from the
    single "caches" record when an instance has only that. Reading `caches`
    alone sent the maps to $USER's database whenever the defaults were in
    default_cache.json. pgHost/pgPort/pgUser/pgDbname override per map."""
    defaults = getattr(configs, "defaults", None) or {}
    db = dict(defaults.get("cache") or getattr(configs, "caches", {}) or {})
    kw = {"user": config.get("pgUser") or db.get("user") or os.getenv("USER"),
          "dbname": config.get("pgDbname") or db.get("dbname") or os.getenv("USER"),
          "keepalives": 1, "keepalives_idle": 30}
    host = config.get("pgHost", db.get("host", ""))
    if host:
        kw["host"] = host
        kw["port"] = int(config.get("pgPort") or db.get("port", 5432))
        if db.get("password"):
            kw["password"] = db["password"]
    return kw


def _connect(kw, tag="", async_commit=False):
    """A shared connection, one per (target, tag) per process.

    `tag` separates pools that need different session settings -- the
    reference queues want synchronous_commit off, which must not apply to the
    identity map sharing the same database. A tag is therefore only worth a
    connection when the setting would actually differ from the server's own;
    see _refs_connection()."""
    key = (tuple(sorted(kw.items())), tag)
    conn = _SHARED_CONNECTIONS.get(key)
    if conn is None or conn.closed:
        conn = psycopg2.connect(**kw)
        # Every statement its own transaction: writes have to be visible to the
        # other workers immediately, and a read must not leave a transaction or
        # a lock behind.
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
        _SHARED_CONNECTIONS[key] = conn
    return conn


def _server_sync_commit(kw):
    """The server's own synchronous_commit, read from a fresh session.

    Asked on the untagged connection, which never SETs it, so what comes back
    is the effective default -- postgresql.conf, ALTER SYSTEM, ALTER DATABASE
    or ALTER ROLE, whichever applies to these credentials. That is exactly
    what a second connection would inherit."""
    target = tuple(sorted(kw.items()))
    if target not in _SERVER_SYNC_COMMIT:
        try:
            conn = _connect(kw)
            with conn.cursor() as cur:
                cur.execute("SHOW synchronous_commit")
                _SERVER_SYNC_COMMIT[target] = cur.fetchone()[0]
        except Exception as e:
            # Unknown: assume the server wants durability, which keeps the
            # separate connection -- the conservative answer either way.
            logger.error(f"could not read synchronous_commit ({e}); assuming 'on'")
            _SERVER_SYNC_COMMIT[target] = "on"
    return _SERVER_SYNC_COMMIT[target]


def _refs_connection(kw, config):
    """The connection the reference queues should use.

    The queues have always taken a connection of their own, for one reason:
    they run with `synchronous_commit = off` and that must not leak onto the
    identity map. When the server already defaults to off the SET is a no-op,
    the separation protects nothing, and the connection is pure overhead --
    one of four per worker, 96 of them across a 24-way build.

    So the tag is claimed only when the session setting would actually differ
    from the server's. Set `"asyncCommit": false` in the map config to never
    want it; point the map at a server with synchronous_commit on and the
    separate connection comes back on its own.

    Sharing is safe because both stores run every statement in autocommit:
    there is no transaction to interleave, each psycopg2 cursor buffers its
    own result at execute time, and the pipeline is one thread per process.
    The one place that briefly is not true is IdMap._set_once, which turns
    autocommit off for a multi-statement merge -- do not add a reference-queue
    call inside it.
    """
    want_async = config.get("asyncCommit", True)
    if want_async and _server_sync_commit(kw) == "off":
        want_async = False
        key = tuple(sorted(kw.items()))
        if key not in _SHARE_NOTED:
            _SHARE_NOTED.add(key)
            logger.warning("refs: sharing the idmap connection "
                  "(server synchronous_commit is already off)")
    return _connect(kw, tag="refs" if want_async else "", async_commit=want_async)


TABLES = """
CREATE TABLE IF NOT EXISTS {idmap} (
    uri   TEXT PRIMARY KEY,
    yuid  TEXT NOT NULL,
    missing_since TEXT
);
CREATE TABLE IF NOT EXISTS {yuids} (
    yuid    TEXT PRIMARY KEY,
    token   TEXT,
    minted  TIMESTAMP DEFAULT now(),
    missing_since TEXT
);
"""

# The registry's presence column. Identify assigns every YUID its clusters
# hold, and a YUID it did not assign has lost every record that carried it
# -- deleted at the source, usually. Those YUIDs are kept for a while so
# the record can come back to the identity it had, then expired
# (`expire_yuids`). Recording that as "the build that last saw it" meant
# stamping all 45M registry rows every build to say that nothing had
# changed; `missing_since` records the complement -- the token of the
# first build that did *not* see the YUID, NULL while it is current -- so
# the writes are proportional to what changed. `token` keeps the build
# that registered the YUID.
#
# The member table carries the same column for the same reason, one URI at
# a time: a member no cluster took this build (its record gone, while the
# YUID lives on through the cluster's other members) is marked missing as
# of that build, cleared if it comes back, and deleted by `expire_yuids`
# once it has been missing long enough. Without it such a row stayed
# forever: its YUID is current, so neither the YUID's expiry nor the
# dead-YUID sweep ever reached it. A marked member still answers its
# YUID (`get(uri)`, the snapshot's ``fwd``), so a returning record claims
# the identity it had and a reference to its URI still resolves, but it is
# left out of its YUID's member set (`get(yuid)`, `get_cluster`,
# `get_multi`, the snapshot's ``members``): merge builds the cluster from
# the records the sources still have, and a deleted record's URI does not
# come back into the merged record's `equivalent`. The cluster of a key
# with no current member reads as having none.
PRESENCE_COLUMN = "missing_since"

# (yuid, uri), not (yuid): get_cluster()'s member scan reads uri for every
# member, so the second column is what makes that scan index-only instead of
# a random heap fetch per member. See IdMap.ensure_covering_indexes(), which
# is how an existing map gets here.
INDEXES = """
CREATE INDEX IF NOT EXISTS {idmap}_yuid_uri_idx ON {idmap} (yuid, uri);
CREATE INDEX IF NOT EXISTS {yuids}_token_idx ON {yuids} (token);
"""


def _changes_members(method):
    """Mark an `IdMap` method that writes the member table: the map's
    snapshot (`storage/idmap/snapshot`) is discarded before it runs, so
    nothing reads a copy the map no longer agrees with."""
    @functools.wraps(method)
    def wrapper(self, *args, **kw):
        # expire_yuids(cutoff, dry_run) only counts when dry_run is set
        if method.__name__ == "expire_yuids" and kw.get("dry_run", args[1] if len(args) > 1 else False):
            return method(self, *args, **kw)
        self._members_changing()
        return method(self, *args, **kw)
    return wrapper


class IdMap(object):
    # True when the table is the map's name for want of a tableName
    _table_from_name = False

    def __init__(self, config):
        self.configs = config["all_configs"]
        # A map's table is its tableName, else its name -- the rule every
        # other map store and `lux list` follow. This used to fall back to
        # "idmap" whatever the map was called, so a second idmap record that
        # only changed its name opened the live map's tables.
        self._table_from_name = not config.get("tableName")
        self.table = config.get("tableName") or config.get("name") or "idmap"
        self.yuid_table = f"{self.table}_yuid"
        # names the snapshot (storage/idmap/snapshot) a write discards
        self.map_name = config.get("name")
        # source names or URI prefixes --expire-yuids never expires
        # (`expiry_prefixes`): records out of this build for now that are
        # to keep their YUIDs when they come back
        self.keep_missing = list(config.get("keepMissing") or [])

        self.prefix_map_out = {"yuid": self.configs.internal_uri}
        for cf in self.configs.external.values():
            self.prefix_map_out[cf["name"]] = cf["namespace"]
        self.prefix_map_in = {v: k for (k, v) in self.prefix_map_out.items()}

        # Curie prefixes of the external sources. Keys are stored shortened
        # and only external namespaces are in the prefix map -- an internal
        # source's uri stays a full http one, and a YUID gets the reserved
        # "yuid" prefix -- so carrying one of these is what marks a key as
        # belonging to an external member.
        self._external_prefixes = frozenset(
            pfx for pfx in self.prefix_map_out if pfx != "yuid")

        self.memory_cache_enabled = False
        self.memory_cache = URICache(capacity=config.get("memoryCacheSize", 200000),
                                     reusable=self._reusable_key)
        self.clean_on_remove = False

        with open(os.path.join(self.configs.data_dir, "idmap_update_token.txt")) as fh:
            token = fh.read().strip()
        if not token.startswith("__") or not token.endswith("__"):
            logger.warning("Idmap Update Token is badly formed, should be 8 character date with leading/trailing __")
            raise ValueError("update token")
        self.update_token = token

        self._conn_kw = _connect_kwargs(config, self.configs)
        self.conn = _connect(self._conn_kw)
        self._ensure_schema()
        # One cursor, reused: these calls run millions of times per build and
        # a fresh cursor per lookup is pure overhead in autocommit
        self._hot = self.conn.cursor()
        self._prepare()


    # ------------------------------------------------------------------ setup

    def _ensure_schema(self):
        """Tables always; indexes only on a table this call just created.

        Every process that opens the map runs this, and merge opens 24 of
        them within a few seconds. `CREATE INDEX IF NOT EXISTS` is a cheap
        catalog check when the index is there -- but when it is *not*, on a
        50M row table, it is a ShareLock and a full build, attempted by all
        24 at once with 23 of them queued behind the one doing it. Index
        changes on a populated map belong to ensure_covering_indexes(), which
        builds CONCURRENTLY and can be run when nothing else is.

        A map that is missing the yuid index still answers every query, just
        by sequential scan, so this says so rather than fixing it."""
        fmt = {"idmap": self.table, "yuids": self.yuid_table}
        with self.conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (self.table,))
            existed = cur.fetchone()[0] is not None
            cur.execute(TABLES.format(**fmt))
            if not existed:
                # empty table: the builds are instant and nothing can be
                # waiting on them
                cur.execute(INDEXES.format(**fmt))
                if self._table_from_name and self.table != "idmap":
                    # Before the name became the default, a map with no
                    # tableName used "idmap": say so if that is what this
                    # installation has, rather than start empty in silence
                    cur.execute("SELECT to_regclass('idmap')")
                    if cur.fetchone()[0] is not None:
                        logger.warning(
                            f"idmap: created an empty table {self.table!r} (the map's "
                            f"name). A table 'idmap' exists; if this map should use it, "
                            f'set "tableName": "idmap" on the map record')
                return
            # A map from before the presence column (the registry's, then
            # the members'). ADD COLUMN of a nullable column with no default
            # is a catalog change, but it still takes the table's ACCESS
            # EXCLUSIVE lock for a moment, so it is only attempted when the
            # catalog says it is missing -- the 24 merge workers must not
            # all queue on it.
            for table in (self.yuid_table, self.table):
                cur.execute("SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass(%s) "
                            "AND attname = %s AND NOT attisdropped",
                            (table, PRESENCE_COLUMN))
                if cur.fetchone() is None:
                    logger.info(f"{table}: adding the {PRESENCE_COLUMN} column")
                    cur.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "
                                f"{PRESENCE_COLUMN} TEXT")
            cur.execute("SELECT 1 FROM pg_index x JOIN pg_class i "
                        "ON i.oid = x.indexrelid JOIN pg_class t "
                        "ON t.oid = x.indrelid WHERE t.relname = %s "
                        "AND i.relname <> %s LIMIT 1",
                        (self.table, f"{self.table}_pkey"))
            if cur.fetchone() is None:
                logger.error(f"*** {self.table} has no index on yuid: every cluster "
                      f"lookup is a sequential scan. Run "
                      f"lux pg-maintain --idmap-indexes")

    def _cursor(self):
        return self.conn.cursor()

    # Single-row statements, prepared once per connection. Without this
    # psycopg2 hands postgres the full text to parse and plan on every call:
    # 34us against 14us for the same lookup, and identity does several per
    # record across tens of millions of records.
    PREPARED = {
        "fwd": "SELECT yuid FROM {t} WHERE uri = $1",
        # a YUID's members are its current rows (see PRESENCE_COLUMN)
        "rev": "SELECT uri FROM {t} WHERE yuid = $1 AND missing_since IS NULL",
        "has_uri": "SELECT 1 FROM {t} WHERE uri = $1",
        "has_yuid": "SELECT 1 FROM {y} WHERE yuid = $1",
        "member_count": "SELECT count(*) FROM {t} WHERE yuid = $1",
        # forward pointer and the class it points at, in one statement. The
        # derived table is the "fwd" lookup; the join is "rev", current
        # members only, LEFT so a YUID whose members are all missing still
        # comes back (with a NULL uri) rather than reading as unknown
        "cluster": "SELECT f.yuid, m.uri FROM (SELECT yuid FROM {t} WHERE uri = $1) f "
                   "LEFT JOIN {t} m ON m.yuid = f.yuid AND m.missing_since IS NULL",
        # "seen by this build": registered by it, or current as of the last
        # identify (see PRESENCE_COLUMN)
        "token_is": "SELECT 1 FROM {y} WHERE yuid = $1 "
                    "AND (token = $2 OR missing_since IS NULL)",
        "token_set": "INSERT INTO {y} (yuid, token) VALUES ($1, $2) "
                     "ON CONFLICT (yuid) DO UPDATE SET missing_since = NULL "
                     "WHERE {y}.missing_since IS NOT NULL",
        "del_uri": "DELETE FROM {t} WHERE uri = $1",
    }

    def _prepare(self):
        self._stmt = {}
        for name, sql in self.PREPARED.items():
            stmt = f"idmap_{name}_{id(self) & 0xffff:x}"
            try:
                self._hot.execute(f"PREPARE {stmt} AS "
                                  + sql.format(t=self.table, y=self.yuid_table))
                self._stmt[name] = stmt
            except (psycopg2.errors.UndefinedTable, psycopg2.errors.UndefinedColumn) as e:
                # The plain-SQL fallback would fail the same way: a table of
                # this name that is not an idmap (CREATE TABLE IF NOT EXISTS
                # left it alone), or the wrong database
                where = f"{self._conn_kw.get('dbname')}@{self._conn_kw.get('host', 'local socket')}"
                raise ValueError(
                    f"idmap: table {self.table!r} in database {where} is not an idmap "
                    f"(needs columns uri, yuid): {str(e).strip().splitlines()[0]}. "
                    f"Point the cache defaults at the pipeline's database, or set "
                    f"tableName on the map record") from e
            except psycopg2.Error as e:
                # Not fatal: the callers fall back to plain SQL, just slower
                logger.error(f"idmap: could not prepare {name}: {str(e).strip()[:80]}")
                self.conn.rollback()

    def _run(self, name, params):
        """EXECUTE a prepared statement, returning the cursor to fetch from."""
        placeholders = ", ".join(["%s"] * len(params))
        self._hot.execute(f"EXECUTE {self._stmt[name]} ({placeholders})", params)
        return self._hot

    @contextmanager
    def _streaming(self, name):
        """A server-side cursor on a connection of its own.

        Named cursors need a transaction to live in, and the shared connection
        is in autocommit -- flipping it would pull the other map stores'
        statements into this transaction. Iteration here is rare and
        long-lived, so a dedicated connection is the right shape anyway."""
        conn = psycopg2.connect(**self._conn_kw)
        try:
            cur = conn.cursor(name=name)
            cur.itersize = 10000
            try:
                yield cur
            finally:
                cur.close()
            conn.commit()
        finally:
            conn.close()

    def shutdown(self):
        """Release this store's own resources.

        The connection is shared with the other map stores in this process, so
        it is deliberately left open -- process exit closes it."""
        if getattr(self, "_hot", None) is not None:
            try:
                self._hot.close()
            except psycopg2.Error:
                pass
            self._hot = None
        self.conn = None

    # --------------------------------------------------- prefix compression
    # Identical to the redis backend: callers pass and receive full URIs, and
    # what is stored is the CURIE form. Keeping the same on-disk shape means a
    # fingerprint or an export is comparable across the two.

    def _reusable_key(self, ikey):
        """Whether this key is worth protecting from the one-shot churn.

        Merge walks a slice of internal records and visits each exactly
        once, so a record's own uri -> yuid entry is inserted and then never
        read again -- as is the member set of the cluster it builds, once
        idmap_equivs has had it two stages later. The keys that do come back
        are the external members: the aat concept or wikidata place that
        thousands of records all reference, which the reidentifier's
        get_multi prefetch asks for over and over.

        Under a single LRU the one-shot keys evict those continuously, which
        is why a 200k cache showed almost no hit rate across 100M records.
        Both kinds are still cached; they no longer compete.
        """
        i = ikey.find(":")
        return i > 0 and ikey[:i] in self._external_prefixes

    def _manage_key_in(self, key):
        if key.startswith("http"):
            for (k, v) in self.prefix_map_in.items():
                if key.startswith(k):
                    key = key.replace(k, f"{v}:")
                    break
        return key

    def _manage_key_out(self, key):
        if not key.startswith("http"):
            for (k, v) in self.prefix_map_out.items():
                if key.startswith(f"{k}:"):
                    key = key.replace(f"{k}:", v)
                    break
        return key

    _manage_value_in = _manage_key_in
    _manage_value_out = _manage_key_out

    # -------------------------------------------------------------- snapshot

    # whether this process has discarded the snapshot since it was last made
    _snapshot_discarded = False

    def _members_changing(self):
        """Discard the map's snapshot before the first write to its member
        table in this process (`_changes_members`); `snapshot.build` makes
        it again and resets the flag. A map that cannot have a snapshot,
        or a test double with no configuration, has nothing to discard."""
        if self._snapshot_discarded:
            return
        self._snapshot_discarded = True
        name = getattr(self, "map_name", None)
        if not name or not getattr(self.configs, "indexes_dir", None):
            return
        from lux_pipeline.storage.idmap import snapshot
        path = snapshot.snapshot_path(self.configs, name)
        try:
            if snapshot.discard(path):
                logger.info(f"idmap {name} is being written: discarded its snapshot {path}")
        except OSError as e:
            # the token check still refuses a snapshot from an earlier
            # build; one from this build would be read as current
            logger.error(f"idmap {name} is being written but its snapshot {path} "
                         f"could not be removed ({e}): remove it by hand")

    # --------------------------------------------------------------- caching

    def enable_memory_cache(self):
        self.memory_cache_enabled = True

    def disable_memory_cache(self):
        self.memory_cache_enabled = False

    # ------------------------------------------------------------------ reads

    def _check_qua(self, key, typ):
        if typ in self.configs.ok_record_types:
            return self.configs.make_qua(key, typ)
        elif typ:
            raise ValueError(typ)
        elif not self.configs.is_qua(key) and self.prefix_map_out["yuid"] not in key:
            raise ValueError(f"Need a type: {key}")
        return key

    def get(self, key, typ=""):
        key = self._check_qua(key, typ)
        ikey = self._manage_key_in(key)

        if self.memory_cache_enabled:
            maybe = self.memory_cache[ikey]
            if maybe is not self.memory_cache.missing:
                return maybe

        out = self._db_get(ikey)
        if out is None:
            return None
        if self.memory_cache_enabled:
            self.memory_cache[ikey] = out
        return out

    def _db_get(self, ikey):
        try:
            if ikey.startswith("yuid:"):
                rows = self._run("rev", (ikey,)).fetchall()
                if not rows:
                    return None
                return {self._manage_value_out(r[0]) for r in rows}
            row = self._run("fwd", (ikey,)).fetchone()
            return self._manage_value_out(row[0]) if row else None
        except Exception as e:
            logger.error(f"idmap lookup failed for {ikey}: {e}")
            self.conn.rollback()
            return None

    # Whether dump_members() below returns the whole truth. The subsidiary
    # map says no, because its table is a partial view of the master.
    supports_member_dump = True

    # Whether identify keeps the member table's `missing_since`
    # (PRESENCE_COLUMN): it asks dump_members for the column and hands
    # back the differences (`record_member_presence`). The subsidiary map
    # says no: its table is a partial view of the master.
    member_presence = True

    def dump_members(self, fh, presence=False):
        """Stream the whole member table to `fh` as `uri<TAB>yuid`, internal
        short form both sides, and return the row count. With `presence`,
        a third column, the member's `missing_since` (blank when current):
        identify's prior lookup and presence diff, and the snapshot, which
        keeps every key but gives a YUID only its current members.

        For the caller that wants the prior YUID of *most* of the map at once.
        Doing that a thousand keys at a time costs one btree descent into
        idmap_pkey (5.9GB) per key, plus a heap fetch for every hit because
        yuid is not in the index -- measured at 2.63 hours for one identify
        run, and that number does not move when a build changes almost
        nothing, because the lookups are how it finds out what changed. One
        sequential scan answers the same question.

        COPY text format, so a literal tab, newline or backslash inside a uri
        would come back escaped. The rest of the phase writes and reads raw
        TSV on the same assumption."""
        cols = f"uri, yuid, coalesce({PRESENCE_COLUMN}, '')" if presence else "uri, yuid"
        with self._cursor() as cur:
            cur.copy_expert(
                f"COPY (SELECT {cols} FROM {self.table}) TO STDOUT", fh)
            return cur.rowcount

    def get_cluster(self, key, typ=""):
        """A key's YUID and that YUID's whole member set, in one round trip.

        `idmap[uri]` followed by `idmap[yuid]` is two sequential single-row
        lookups for what is one answer, and merge does it for every record --
        43.8M pairs, 9.35 worker-hours in the last build. Membership is
        derived from the yuid column here rather than stored separately, so a
        single statement can resolve the forward pointer and return the class
        it points at.

        Returns (yuid, members), or (None, None) when the key is unknown.
        The members are the YUID's current rows: one marked missing (see
        PRESENCE_COLUMN) is left out, and a YUID whose rows are all marked
        answers with an empty set. No rows back means the forward lookup
        missed.

        Caches exactly what the two calls it replaces cached, under the same
        two keys: callers downstream (the reidentifier's prefetch, merge's
        idmap_equivs) depend on the member set being resident afterwards.
        """
        key = self._check_qua(key, typ)
        ikey = self._manage_key_in(key)

        if self.memory_cache_enabled:
            # misses are never cached (see get/get_multi), so a hit here is a
            # real YUID
            yuid = self.memory_cache[ikey]
            if yuid is not self.memory_cache.missing:
                members = self.memory_cache[self._manage_value_in(yuid)]
                if members is not self.memory_cache.missing:
                    return (yuid, members)
                return (yuid, self.get(yuid))

        try:
            rows = self._run("cluster", (ikey,)).fetchall()
        except Exception as e:
            # Correctness over speed: fall back to the two lookups this
            # method exists to replace rather than reporting a missing YUID,
            # which merge would turn into a skipped record.
            logger.error(f"idmap cluster lookup failed for {ikey}: {e}")
            self.conn.rollback()
            yuid = self.get(key)
            return (yuid, self.get(yuid)) if yuid else (None, None)

        if not rows:
            return (None, None)
        iyuid = rows[0][0]
        yuid = self._manage_value_out(iyuid)
        members = {self._manage_value_out(r[1]) for r in rows if r[1] is not None}
        if self.memory_cache_enabled:
            self.memory_cache[ikey] = yuid
            if members:
                # an empty set is what get(yuid) answers None for
                self.memory_cache[iyuid] = members
        return (yuid, members)

    def get_multi(self, keys, chunk=1000, strict=False):
        """Resolve many keys in one round trip each way. Same semantics as
        get(); this is the call that makes the database version cheap, so the
        hot loops should prefer it. A failed lookup is logged and its batch
        answered None, unless `strict` (`lux update`, which must never take
        a failure for a key the map does not hold): then it raises."""
        out = {}
        need_str, need_set = [], []
        for key in keys:
            if not self.configs.is_qua(key) and self.prefix_map_out["yuid"] not in key:
                raise ValueError(f"Need a type: {key}")
            ikey = self._manage_key_in(key)
            if self.memory_cache_enabled:
                maybe = self.memory_cache[ikey]
                if maybe is not self.memory_cache.missing:
                    out[key] = maybe
                    continue
            (need_set if ikey.startswith("yuid:") else need_str).append((key, ikey))

        for i in range(0, len(need_str), chunk):
            batch = need_str[i:i + chunk]
            found = {}
            try:
                with self._cursor() as cur:
                    cur.execute(f"SELECT uri, yuid FROM {self.table} WHERE uri = ANY(%s)",
                                ([ik for _, ik in batch],))
                    found = {r[0]: r[1] for r in cur.fetchall()}
            except Exception as e:
                if strict:
                    raise
                logger.error(f"idmap batch lookup failed ({len(batch)} keys): {e}")
            for key, ikey in batch:
                raw = found.get(ikey)
                v = self._manage_value_out(raw) if raw else None
                out[key] = v
                # Don't cache misses -- they ride along free in the next batch
                # but would evict hits.
                if self.memory_cache_enabled and v is not None:
                    self.memory_cache[ikey] = v

        for i in range(0, len(need_set), chunk):
            batch = need_set[i:i + chunk]
            members = {}
            try:
                with self._cursor() as cur:
                    cur.execute(f"SELECT yuid, uri FROM {self.table} WHERE yuid = ANY(%s) "
                                f"AND {PRESENCE_COLUMN} IS NULL",
                                ([ik for _, ik in batch],))
                    for yuid, uri in cur.fetchall():
                        members.setdefault(yuid, set()).add(self._manage_value_out(uri))
            except Exception as e:
                if strict:
                    raise
                logger.error(f"idmap batch member lookup failed ({len(batch)} keys): {e}")
            for key, ikey in batch:
                v = members.get(ikey)
                out[key] = v
                if self.memory_cache_enabled and v is not None:
                    self.memory_cache[ikey] = v
        return out

    def has_item(self, key):
        ikey = self._manage_key_in(key)
        # A YUID exists if it is registered, even with no members yet: set()
        # checks this before assigning to it.
        which = "has_yuid" if ikey.startswith("yuid:") else "has_uri"
        return self._run(which, (ikey,)).fetchone() is not None

    def count(self, key):
        """Members of a YUID."""
        ikey = self._manage_key_in(key)
        return self._run("member_count", (ikey,)).fetchone()[0]

    def iter_keys(self, **kw):
        """Every key, both directions, to match the redis backend's view."""
        stamp = f"{time.time()}".replace(".", "_")
        with self._streaming(f"idmap_iter_{stamp}") as cur:
            cur.execute(f"SELECT uri FROM {self.table}")
            for (uri,) in cur:
                yield self._manage_key_out(uri)
        with self._streaming(f"idmap_iter_y_{stamp}") as cur:
            cur.execute(f"SELECT yuid FROM {self.yuid_table}")
            for (yuid,) in cur:
                yield self._manage_key_out(yuid)

    def keys(self, **kw):
        return list(self.iter_keys(**kw))

    def __len__(self):
        """Estimated, not exact -- and deliberately so.

        Callers want a truthiness test or a rough size (testinstall,
        initialize, lux counts, restore's emptiness check); an exact count of a ~97M row
        map is a 7.5s scan, the catalog estimate 3ms.

        reltuples is maintained by ANALYZE and autovacuum and drifts between
        them, which is fine for every caller here (a truthiness test and a
        report). It reads -1 on a table that has never been analysed, so a
        non-positive estimate falls back to an existence check rather than
        claiming the map is empty."""
        with self._cursor() as cur:
            cur.execute("SELECT coalesce(sum(reltuples), 0)::bigint FROM pg_class "
                        "WHERE oid IN (to_regclass(%s), to_regclass(%s))",
                        (self.table, self.yuid_table))
            row = cur.fetchone()
            n = int(row[0]) if row and row[0] is not None else 0
            if n > 0:
                return n
            cur.execute(f"SELECT 1 FROM {self.table} LIMIT 1")
            return 1 if cur.fetchone() else 0

    # ----------------------------------------------------------------- writes

    @_changes_members
    def mint(self, key, slug, typ=""):
        """Assign a new YUID to a key, or adopt the one another worker just
        assigned.

        The INSERT decides the race: whoever gets the row wins, and the value
        that comes back is the YUID to use. In redis this was an SADD followed
        by a separate SET, with a window in between."""
        if typ in self.configs.ok_record_types:
            key = self.configs.make_qua(key, typ)
        elif typ:
            raise ValueError(f"Unknown type: {typ}")
        elif not self.configs.is_qua(key):
            raise ValueError(f"Need a type: {key}")

        uu = str(uuid.uuid4())
        base = self.prefix_map_out["yuid"]
        value = f"{base}{slug}/{uu}" if slug else f"{base}{uu}"
        ikey = self._manage_key_in(key)
        ivalue = self._manage_value_in(value)

        with self._cursor() as cur:
            cur.execute(f"INSERT INTO {self.yuid_table} (yuid, token) VALUES (%s, %s) "
                        f"ON CONFLICT (yuid) DO NOTHING", (ivalue, self.update_token))
            # DO NOT add `WHERE ... IS DISTINCT FROM` here, however much this
            # looks like the no-op rewrite that assign_bulk had. The update is
            # deliberately a no-op -- it assigns the column to itself -- and
            # exists only so RETURNING fires on conflict and hands back
            # whoever won the race. A WHERE that filtered it out would return
            # no row, and the caller could not tell "I minted this" from
            # "someone else did".
            cur.execute(
                f"INSERT INTO {self.table} (uri, yuid) VALUES (%s, %s) "
                f"ON CONFLICT (uri) DO UPDATE SET yuid = {self.table}.yuid "
                f"RETURNING yuid", (ikey, ivalue))
            got = cur.fetchone()[0]
        if got != ivalue:
            # Someone else minted for this key first; theirs is the identity.
            # Drop the registry row we speculatively created.
            with self._cursor() as cur:
                cur.execute(f"DELETE FROM {self.yuid_table} WHERE yuid = %s "
                            f"AND NOT EXISTS (SELECT 1 FROM {self.table} WHERE yuid = %s)",
                            (ivalue, ivalue))
            value = self._manage_value_out(got)
        if self.memory_cache_enabled:
            self.memory_cache[ikey] = value
        return value

    @_changes_members
    def set(self, key, value, typ=""):
        """Assign key to an existing YUID, merging whatever class it was in.

        The merge is the whole point: if key already belongs to another YUID,
        every member of that class moves too, so the two become one. That is a
        single UPDATE here."""
        if typ in self.configs.ok_record_types:
            key = self.configs.make_qua(key, typ)
        elif typ:
            raise ValueError(typ)
        elif not self.configs.is_qua(key):
            raise ValueError(f"Need a type: {key}")

        if value not in self:
            raise ValueError(f"Unknown YUID {value}")
        ikey = self._manage_key_in(key)
        ivalue = self._manage_value_in(value)

        for attempt in range(DEADLOCK_RETRIES):
            try:
                return self._set_once(ikey, ivalue, key, value)
            except psycopg2.extensions.TransactionRollbackError as e:
                # Two workers merging overlapping classes; one is chosen as
                # the victim. Transient -- run it again.
                if attempt == DEADLOCK_RETRIES - 1:
                    logger.error(f"idmap.set({key}) deadlocked {DEADLOCK_RETRIES} times: {e}")
                    raise
                time.sleep(DEADLOCK_BACKOFF * (attempt + 1) * (0.5 + random.random()))

    def _set_once(self, ikey, ivalue, key, value):
        self.conn.autocommit = False
        try:
            with self._cursor() as cur:
                cur.execute(f"SELECT yuid FROM {self.table} WHERE uri = %s FOR UPDATE", (ikey,))
                row = cur.fetchone()
                old = row[0] if row else None

                if old == ivalue:
                    self.conn.rollback()
                    return

                if old is not None:
                    # Serialise the two classes in a canonical order so two
                    # workers merging the same pair queue instead of deadlock
                    lo, hi = sorted([old, ivalue])
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))", (lo, hi))
                    logger.debug(f"key: {key} old: {old} new value: {value}")
                    cur.execute(f"SELECT uri FROM {self.table} WHERE yuid = %s", (old,))
                    moved = [r[0] for r in cur.fetchall()]
                    cur.execute(f"UPDATE {self.table} SET yuid = %s WHERE yuid = %s", (ivalue, old))
                    cur.execute(f"DELETE FROM {self.yuid_table} WHERE yuid = %s", (old,))
                else:
                    moved = []

                # Needs no IS DISTINCT FROM guard: the SELECT ... FOR UPDATE
                # above already returned early when old == ivalue, so reaching
                # here means the value really is changing.
                cur.execute(f"INSERT INTO {self.table} (uri, yuid) VALUES (%s, %s) "
                            f"ON CONFLICT (uri) DO UPDATE SET yuid = EXCLUDED.yuid",
                            (ikey, ivalue))
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            self.conn.autocommit = True

        if self.memory_cache_enabled:
            for m in moved:
                del self.memory_cache[m]
            if old:
                del self.memory_cache[old]
            del self.memory_cache[ivalue]
            self.memory_cache[ikey] = value
        return True

    @_changes_members
    def assign_bulk(self, items):
        """Assign whole clusters at once: the identity phase's write path.

        `items` is an iterable of (yuid, members, prior) where members are full
        member URIs and prior maps a member to the YUID it currently holds, if
        any. Every member is pointed at yuid, and a yuid no member held
        before -- one identify minted -- is registered under the current
        update token.

        A member whose prior already *is* yuid is skipped entirely -- see the
        comment on the member upsert below. The caller is trusted on that:
        prior comes from a get_multi() against this same map, and identify is
        the only writer, so within one run it cannot go stale.

        Which YUIDs this build saw is not recorded here. It used to be: every
        cluster's yuid was upserted with the build token, 45.5M rows per
        build, each serialized, sent and probed against the registry's
        primary key and -- the token being new every build -- actually
        rewritten, for a fact nothing read. Presence is now the registry
        diffed against the clusters once, after the apply (`dump_registry`
        and `record_presence`), with writes proportional to what changed.

        Detaching a member from its old YUID needs no work here: membership is
        derived from the yuid column, so re-pointing the row *is* the removal.
        On redis it takes an SREM against a second structure that can disagree
        with the first."""
        stats = {"set": 0, "moved": 0, "clusters": 0, "unchanged": 0}
        # Dict rather than list: two rows for one uri in a single
        # execute_values would fail with "cannot affect row a second time",
        # and a duplicate here means a clustering bug, not a load that should
        # die halfway through.
        rows = {}
        minted = {}
        for yuid, members, prior in items:
            iyuid = self._manage_value_in(yuid)
            stats["clusters"] += 1
            held = False
            for m in members:
                stats["set"] += 1
                old = (prior or {}).get(m)
                if old == yuid:
                    held = True
                if old and old != yuid:
                    stats["moved"] += 1
                if old == yuid:
                    # Already points here, so there is nothing to write and
                    # nothing to send: see the member upsert below.
                    stats["unchanged"] += 1
                    continue
                rows[self._manage_key_in(m)] = iyuid
            if not held:
                # No member held it: minted by this identify (a cluster that
                # won a claim has voters that held it). The registry row has
                # to exist before merge asks `yuid in idmap`.
                minted[iyuid] = self.update_token
        if not minted and not rows:
            return stats
        with self._cursor() as cur:
            if minted:
                # DO NOTHING: a re-minted uuid5 that is still registered
                # keeps its row (and its minted time); record_presence
                # clears its missing_since if it had one.
                psycopg2.extras.execute_values(
                    cur,
                    f"INSERT INTO {self.yuid_table} (yuid, token) VALUES %s "
                    f"ON CONFLICT (yuid) DO NOTHING",
                    list(minted.items()), page_size=1000)
            if not rows:
                return stats
            # The WHERE is what stops a re-run rewriting the whole map.
            # Re-running identify over unchanged data computes the same
            # clusters, so every member already points at the YUID being
            # written -- measured on a production run, `touched.tsv` (a line
            # per member that actually moved) held exactly ONE entry against
            # ~45M members. Without the guard all 45M rows are rewritten to
            # the value they already hold: a new tuple version, a WAL record
            # and a dead tuple each, for nothing. That is where the 9.1% dead
            # tuples in idmap came from.
            #
            # What the guard cannot save is getting here at all. Every one of
            # those 45M rows was still serialized, sent, and probed against
            # idmap_pkey (5.9GB) for the server to conclude there was nothing
            # to do, at roughly 0.7ms of random btree descent apiece -- 10.7
            # of the 14.1 hours a measured identify run spent, with the
            # process 68% off-CPU waiting for exactly this. Hence the skip
            # above: prior already says what the row holds, so an unchanged
            # member never reaches the network.
            #
            # No staleness argument needed, unlike merge_refs: this is one
            # atomic statement, and if the stored yuid already equals the new
            # one there is nothing to do. Same guard as token_set and
            # merge_refs.
            psycopg2.extras.execute_values(
                cur,
                f"INSERT INTO {self.table} (uri, yuid) VALUES %s "
                f"ON CONFLICT (uri) DO UPDATE SET yuid = EXCLUDED.yuid "
                f"WHERE {self.table}.yuid IS DISTINCT FROM EXCLUDED.yuid",
                list(rows.items()), page_size=1000)
        if self.memory_cache_enabled:
            for uri in rows:
                del self.memory_cache[uri]
        return stats

    # ------------------------------------------------------------- presence
    # Which YUIDs the last identify assigned, as the registry's
    # `missing_since` column (see PRESENCE_COLUMN). Identify dumps the
    # registry, diffs it against the clusters it just applied in its own
    # sort pipeline, and hands back only the differences.

    def dump_registry(self, fh):
        """Stream the registry to `fh` as ``yuid<TAB>missing_since``
        (internal short form, blank when current); the row count.

        The identify-side counterpart of `dump_members`: one sequential
        scan instead of a probe per YUID. COPY text format: see the note
        on `dump_members`."""
        with self._cursor() as cur:
            cur.copy_expert(
                f"COPY (SELECT yuid, coalesce({PRESENCE_COLUMN}, '') "
                f"FROM {self.yuid_table}) TO STDOUT", fh)
            return cur.rowcount

    def record_presence(self, missing=(), returned=(), new=(), chunk=1000):
        """Apply the presence diff identify computed: `missing` are
        registered YUIDs this build assigned to no cluster (their
        `missing_since` becomes the current token, if not already set),
        `returned` are assigned YUIDs that had one (cleared), `new` are
        assigned YUIDs with no registry row at all (registered). Full URIs,
        any iterables; a count of rows changed per kind."""
        counts = {"missing": 0, "returned": 0, "new": 0}
        y, col = self.yuid_table, PRESENCE_COLUMN
        for batch in _chunked((self._manage_value_in(v) for v in missing), chunk):
            with self._cursor() as cur:
                cur.execute(f"UPDATE {y} SET {col} = %s WHERE yuid = ANY(%s) "
                            f"AND {col} IS NULL", (self.update_token, batch))
                counts["missing"] += cur.rowcount
        for batch in _chunked((self._manage_value_in(v) for v in returned), chunk):
            with self._cursor() as cur:
                cur.execute(f"UPDATE {y} SET {col} = NULL WHERE yuid = ANY(%s) "
                            f"AND {col} IS NOT NULL", (batch,))
                counts["returned"] += cur.rowcount
        for batch in _chunked((self._manage_value_in(v) for v in new), chunk):
            with self._cursor() as cur:
                psycopg2.extras.execute_values(
                    cur,
                    f"INSERT INTO {y} (yuid, token) VALUES %s ON CONFLICT (yuid) DO NOTHING",
                    [(v, self.update_token) for v in batch], page_size=chunk)
                counts["new"] += max(cur.rowcount, 0)
        return counts

    def record_member_presence(self, missing=(), returned=(), chunk=1000):
        """The members' presence diff, as `record_presence` is the
        registry's: `missing` are member keys this build put in no cluster
        (`missing_since` becomes the current token, if not already set),
        `returned` are ones it did that were marked (cleared). Keys as
        stored -- internal short form, as `dump_members` writes them,
        which is where identify found them. A count of rows changed per
        kind. Not `_changes_members`: the snapshot holds no presence."""
        counts = {"missing": 0, "returned": 0}
        t, col = self.table, PRESENCE_COLUMN
        for batch in _chunked(missing, chunk):
            with self._cursor() as cur:
                cur.execute(f"UPDATE {t} SET {col} = %s WHERE uri = ANY(%s) "
                            f"AND {col} IS NULL", (self.update_token, batch))
                counts["missing"] += cur.rowcount
        for batch in _chunked(returned, chunk):
            with self._cursor() as cur:
                cur.execute(f"UPDATE {t} SET {col} = NULL WHERE uri = ANY(%s) "
                            f"AND {col} IS NOT NULL", (batch,))
                counts["returned"] += cur.rowcount
        return counts

    @staticmethod
    def expiry_token(days, now=None):
        """The build token `days` before `now` (a date or datetime; default
        today), in the ``__YYYYMMDD__`` form tokens take. Tokens compare as
        strings: ``__20260501__`` and ``__20260501a__`` both sort before
        ``__20260502__``, so "missing_since < this" is every YUID that went
        missing on an earlier day."""
        now = now or datetime.date.today()
        day = now - datetime.timedelta(days=days)
        return f"__{day.year}{day.month:02d}{day.day:02d}__"

    def missing_member_summary(self):
        """``(count, oldest token)`` of the member rows currently missing
        whose YUID is not: what `expire_yuids` deletes one URI at a time.
        A scan of the member table."""
        y, col = self.yuid_table, PRESENCE_COLUMN
        with self._cursor() as cur:
            cur.execute(f"SELECT count(*), min(m.{col}) FROM {self.table} m "
                        f"WHERE m.{col} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {y} "
                        f"WHERE {y}.yuid = m.yuid AND {y}.{col} IS NOT NULL)")
            n, oldest = cur.fetchone()
        return n, oldest

    def missing_summary(self):
        """``(count, oldest token)`` of the YUIDs currently missing."""
        with self._cursor() as cur:
            cur.execute(f"SELECT count(*), min({PRESENCE_COLUMN}) FROM {self.yuid_table} "
                        f"WHERE {PRESENCE_COLUMN} IS NOT NULL")
            n, oldest = cur.fetchone()
        return n, oldest

    def expiry_report(self, cutoff, only=(), keep=()):
        """What `expire_yuids` with these arguments would delete, and why
        the rest of what is missing stays: ``{"yuids": {...}, "uris":
        {...}}``, each with

        - ``missing``: every missing row: the YUIDs no cluster took; the
          member URIs no cluster took under a YUID that is not expiring
        - ``oldest``: the earliest ``missing_since`` among them
        - ``outside``: not under `only` (0 without it)
        - ``recent``: missing since `cutoff` or later, kept for now
        - ``kept``: missing longer, kept by `keep` (the idmap's keepMissing)
        - ``expiring``: what would be deleted

        so ``missing = outside + recent + kept + expiring``; and
        ``yuids["members"]``, the member rows the expiring YUIDs take with
        them. One scan of the registry, one of the member table (and a
        join for ``members``)."""
        t, y, col = self.table, self.yuid_table, PRESENCE_COLUMN
        scope_y, scope_m = self._expiry_filters(list(only), [])
        exp_y, exp_m = self._expiry_filters(list(only), list(keep))

        def breakdown(cur, table, alias, base, base_params, scope, expiring):
            (s_sql, s_params), (e_sql, e_params) = scope(alias), expiring(alias)
            cur.execute(
                f"SELECT count(*), min({alias}.{col}), "
                f"count(*) FILTER (WHERE TRUE{s_sql}), "
                f"count(*) FILTER (WHERE {alias}.{col} < %s{s_sql}), "
                f"count(*) FILTER (WHERE {alias}.{col} < %s{e_sql}) "
                f"FROM {table} {alias} WHERE {alias}.{col} IS NOT NULL{base}",
                (*s_params, cutoff, *s_params, cutoff, *e_params, *base_params))
            missing, oldest, in_scope, old, expiring_n = cur.fetchone()
            return {"missing": missing, "oldest": oldest, "outside": missing - in_scope,
                    "recent": in_scope - old, "kept": old - expiring_n,
                    "expiring": expiring_n}

        ey_sql, ey_params = exp_y(y)
        with self._cursor() as cur:
            logger.info(f"{y}: counting the missing YUIDs")
            yuids = breakdown(cur, y, "r", "", (), scope_y, exp_y)
            logger.info(f"{t}: counting the member rows of the YUIDs that expire")
            cur.execute(f"SELECT count(*) FROM {t} m JOIN {y} ON m.yuid = {y}.yuid "
                        f"WHERE {y}.{col} < %s{ey_sql}", (cutoff, *ey_params))
            yuids["members"] = cur.fetchone()[0]
            logger.info(f"{t}: counting the missing member URIs")
            uris = breakdown(cur, t, "m", f" AND NOT EXISTS (SELECT 1 FROM {y} WHERE "
                             f"{y}.yuid = m.yuid AND {y}.{col} < %s{ey_sql})",
                             (cutoff, *ey_params), scope_m, exp_m)
        return {"yuids": yuids, "uris": uris, "cutoff": cutoff}

    def expiry_prefixes(self, entries):
        """The stored-key prefixes `entries` name, for `expire_yuids`'s
        `only` and `keep`. An entry is a source name (an external source's
        keys are stored ``<name>:...``, an internal one's under its
        namespace), a URI prefix (as written, for keys stored whole, and as
        each external source's ``<name>:`` whose namespace it covers, or
        shortened when it is longer than one), or a stored prefix ending
        in ``:`` (``viaf:``, keys a source no longer configured left).
        ValueError for anything else: a typo must not widen nothing into
        everything."""
        external = {k for k in self.prefix_map_out if k != "yuid"}
        internal = getattr(self.configs, "internal", None) or {}
        out = set()
        for entry in entries:
            entry = entry.strip()
            if not entry:
                continue
            if entry in external:
                out.update((f"{entry}:", self.prefix_map_out[entry]))
            elif entry in internal:
                out.add(internal[entry]["namespace"])
            elif entry.startswith(("http://", "https://")):
                out.add(entry)
                short = self._manage_key_in(entry)
                if short != entry:
                    out.add(short)
                out.update(f"{name}:" for name in external
                           if self.prefix_map_out[name].startswith(entry))
            elif entry.endswith(":") and "/" not in entry:
                out.add(entry)
            else:
                raise ValueError(f"{entry!r} is neither a source, a URI prefix "
                                 f"(http...) nor a stored prefix ending ':'")
        return sorted(out)

    @staticmethod
    def _like_any(prefixes):
        """``LIKE ANY`` patterns matching keys that start with `prefixes`,
        the wildcards in them escaped."""
        return [p.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
                for p in prefixes]

    def _expiry_filters(self, only, keep):
        """The SQL each expiry statement adds for `only` / `keep` (stored
        prefixes), as two functions of the alias of the row being chosen:
        one for a YUID (kept when any member is under `keep`; with `only`,
        taken only when every member is under it), one for a member row
        (under `only`; not when its YUID has a member under `keep`). Each
        returns ``(sql, params)``; both empty without prefixes, so the
        statements are what they always were."""
        t = self.table
        keep_pats = self._like_any(keep) if keep else None
        only_pats = self._like_any(only) if only else None

        def for_yuid(alias):
            sql, params = "", []
            if keep_pats:
                sql += (f" AND NOT EXISTS (SELECT 1 FROM {t} k WHERE k.yuid = {alias}.yuid "
                        f"AND k.uri LIKE ANY(%s))")
                params.append(keep_pats)
            if only_pats:
                sql += (f" AND NOT EXISTS (SELECT 1 FROM {t} o WHERE o.yuid = {alias}.yuid "
                        f"AND NOT (o.uri LIKE ANY(%s)))")
                params.append(only_pats)
            return sql, params

        def for_member(alias):
            sql, params = "", []
            if only_pats:
                sql += f" AND {alias}.uri LIKE ANY(%s)"
                params.append(only_pats)
            if keep_pats:
                sql += (f" AND NOT EXISTS (SELECT 1 FROM {t} k WHERE k.yuid = {alias}.yuid "
                        f"AND k.uri LIKE ANY(%s))")
                params.append(keep_pats)
            return sql, params

        return for_yuid, for_member

    @_changes_members
    def expire_yuids(self, cutoff, dry_run=False, chunk=1000, only=(), keep=()):
        """Delete what went missing before the `cutoff` token
        (`expiry_token`). First the YUIDs, member rows and registry rows
        both -- a record that comes back after this mints afresh. The
        member rows are what kept its old identity reachable (the prior
        lookup still found them), so they go with it; `delete_empty_yuids`
        never reaches a YUID whose members stayed. Then the member rows
        missing since before `cutoff` under a YUID that is not (`uris`):
        records gone whose clusters live on through other members, which
        neither of those ever reached; a YUID left with no member at all
        goes too. ``{"yuids", "members", "uris", "cutoff"}``; with
        `dry_run` the counts only.

        Each batch is deleted as it is read and commits on its own, so an
        expiry stopped part way leaves the map whole, and the same call
        again deletes the rest.

        `only` and `keep` are stored-key prefixes (`expiry_prefixes`).
        With `only`, a YUID expires only when every member it has is under
        one, and a member URI only when it is; with `keep`, nothing
        expires under one, and a YUID with any member under one is kept
        whole, members and all. `keep` wins over `only`."""
        t, y, col = self.table, self.yuid_table, PRESENCE_COLUMN
        out = {"yuids": 0, "members": 0, "uris": 0, "cutoff": cutoff}
        for_yuid, for_member = self._expiry_filters(list(only), list(keep))
        y_sql, y_params = for_yuid(y)
        if dry_run:
            m_sql, m_params = for_member("m")
            with self._cursor() as cur:
                logger.info(f"{y}: counting the YUIDs missing since before {cutoff}")
                cur.execute(f"SELECT count(*) FROM {y} WHERE {col} < %s{y_sql}",
                            (cutoff, *y_params))
                out["yuids"] = cur.fetchone()[0]
                logger.info(f"{t}: counting their member rows")
                cur.execute(f"SELECT count(*) FROM {t} m JOIN {y} "
                            f"ON m.yuid = {y}.yuid WHERE {y}.{col} < %s{y_sql}",
                            (cutoff, *y_params))
                out["members"] = cur.fetchone()[0]
                logger.info(f"{t}: counting the member URIs missing since before {cutoff}")
                cur.execute(f"SELECT count(*) FROM {t} m WHERE m.{col} < %s{m_sql} "
                            f"AND NOT EXISTS (SELECT 1 FROM {y} WHERE {y}.yuid = m.yuid "
                            f"AND {y}.{col} < %s{y_sql})",
                            (cutoff, *m_params, cutoff, *y_params))
                out["uris"] = cur.fetchone()[0]
            return out
        # Each list is read through a server-side cursor on a connection of
        # its own and deleted a batch at a time as it arrives, on the shared
        # one: never held whole here (49M member URIs read into a list were
        # over 10GB). The cursor reads from the snapshot its transaction
        # took, so rows the deletes commit meanwhile do not disturb it; that
        # snapshot holds back VACUUM's horizon until the list is read, which
        # the --vacuum after an expiry is there for anyway.
        logger.info(f"{y}: deleting the YUIDs missing since before {cutoff}, "
                    f"and their member rows, as they are read")
        progress = LoopProgress(f"{y}: deleting YUIDs and their member rows")
        dead = False
        with self._streaming(f"idmap_expire_{id(self) & 0xffff:x}") as stream:
            stream.execute(f"SELECT yuid FROM {y} WHERE {col} < %s{y_sql}", (cutoff, *y_params))
            for batch in _chunked((row[0] for row in stream), chunk):
                dead = True
                with self._cursor() as cur:
                    cur.execute(f"DELETE FROM {t} WHERE yuid = ANY(%s)", (batch,))
                    out["members"] += cur.rowcount
                    cur.execute(f"DELETE FROM {y} WHERE yuid = ANY(%s)", (batch,))
                    out["yuids"] += cur.rowcount
                progress.add(len(batch),
                             f"{out['yuids']:,} YUIDs, {out['members']:,} member rows")
        progress.done(f"{out['yuids']:,} YUIDs, {out['members']:,} member rows")
        logger.info(f"{t}: deleting the member URIs missing since before {cutoff} "
                    f"as they are read")
        progress = LoopProgress(f"{t}: deleting member URIs")
        stale = False
        emptied = 0
        with self._streaming(f"idmap_expire_uris_{id(self) & 0xffff:x}") as stream:
            m_sql, m_params = for_member(t)
            stream.execute(f"SELECT uri, yuid FROM {t} WHERE {col} < %s{m_sql}",
                           (cutoff, *m_params))
            for batch in _chunked(((row[0], row[1]) for row in stream), chunk):
                stale = True
                with self._cursor() as cur:
                    cur.execute(f"DELETE FROM {t} WHERE uri = ANY(%s) AND {col} < %s",
                                ([u for u, _ in batch], cutoff))
                    out["uris"] += cur.rowcount
                    # a YUID left with no member goes: checked after each
                    # batch its URIs were in, so the last of them finds it
                    # empty however the scan spread them
                    emptied += self._delete_empty(cur, sorted({v for _, v in batch}))
                progress.add(len(batch), f"{out['uris']:,} deleted, "
                                         f"{emptied:,} YUIDs left with none")
        progress.done(f"{out['uris']:,} deleted, {emptied:,} YUIDs left with none")
        out["yuids"] += emptied
        if dead or stale:
            self.memory_cache.clear()
        return out

    def _delete_empty(self, cur, ikeys):
        """Delete the YUIDs among `ikeys` (stored form) with no member left;
        how many went."""
        cur.execute(
            f"DELETE FROM {self.yuid_table} y WHERE y.yuid = ANY(%s) "
            f"AND NOT EXISTS (SELECT 1 FROM {self.table} m WHERE m.yuid = y.yuid)",
            (ikeys,))
        return cur.rowcount

    def delete_empty_yuids(self, yuids):
        """Drop the YUIDs among `yuids` that have no members left.

        The redis version has to read each set and check whether anything but
        an update token survives; here the members are rows, so "no members"
        is a NOT EXISTS and the whole sweep is one statement per batch."""
        ikeys = [self._manage_value_in(y) for y in yuids]
        dead = 0
        progress = LoopProgress(f"{self.yuid_table}: deleting YUIDs left with no member",
                                len(ikeys))
        for i in range(0, len(ikeys), 1000):
            batch = ikeys[i:i + 1000]
            with self._cursor() as cur:
                dead += self._delete_empty(cur, batch)
            progress.add(len(batch), f"{dead:,} deleted")
        progress.done(f"{dead:,} deleted")
        return dead

    @_changes_members
    def _add(self, key, *values):
        """Put values into a YUID's class directly. Kept for the callers that
        use it; prefer set(), which handles the merge."""
        ikey = self._manage_key_in(key)
        ivalues = [self._manage_value_in(v) for v in values]
        with self._cursor() as cur:
            if ikey.startswith("yuid:"):
                cur.execute(f"INSERT INTO {self.yuid_table} (yuid) VALUES (%s) "
                            f"ON CONFLICT (yuid) DO NOTHING", (ikey,))
                # guarded for the same reason as assign_bulk
                psycopg2.extras.execute_values(
                    cur,
                    f"INSERT INTO {self.table} (uri, yuid) VALUES %s "
                    f"ON CONFLICT (uri) DO UPDATE SET yuid = EXCLUDED.yuid "
                    f"WHERE {self.table}.yuid IS DISTINCT FROM EXCLUDED.yuid",
                    [(v, ikey) for v in ivalues])
            else:
                raise ValueError(f"_add expects a YUID, got {key}")
        return len(ivalues)

    @_changes_members
    def _remove(self, key, value):
        """Take one member out of a class. The update token is a column now,
        so a token is never a member and this only ever removes real ones."""
        ikey = self._manage_key_in(key)
        ivalue = self._manage_value_in(value)
        if ivalue.startswith("__"):
            # Tokens are a column here, not members, so there is nothing to
            # remove -- but a caller removing one is cleaning up a YUID whose
            # last real member has gone. Redis dropped the set when it
            # emptied; do the same to the registry row. (Nothing in the
            # pipeline calls _remove on this map now.)
            with self._cursor() as cur:
                cur.execute(f"DELETE FROM {self.yuid_table} WHERE yuid = %s AND NOT EXISTS "
                            f"(SELECT 1 FROM {self.table} WHERE yuid = %s)", (ikey, ikey))
            return
        with self._cursor() as cur:
            cur.execute(f"DELETE FROM {self.table} WHERE uri = %s AND yuid = %s", (ivalue, ikey))
            if self.clean_on_remove:
                cur.execute(f"DELETE FROM {self.yuid_table} WHERE yuid = %s AND NOT EXISTS "
                            f"(SELECT 1 FROM {self.table} WHERE yuid = %s)", (ikey, ikey))
        if self.memory_cache_enabled:
            del self.memory_cache[ivalue]
            del self.memory_cache[ikey]

    @_changes_members
    def delete(self, key, typ=""):
        if typ in self.configs.ok_record_types:
            key = self.configs.make_qua(key, typ)
        elif typ:
            raise ValueError(typ)
        elif not self.configs.is_qua(key):
            raise ValueError(f"Need a type: {key}")
        ikey = self._manage_key_in(key)
        if ikey.startswith("yuid:"):
            raise ValueError(f"{key} is a YUID and cannot be manually deleted")
        self._run("del_uri", (ikey,))
        if self.memory_cache_enabled:
            del self.memory_cache[ikey]
        return None

    def _force_delete(self, key, typ=""):
        if typ in self.configs.ok_record_types:
            key = self.configs.make_qua(key, typ)
        return self.delete(key)

    def delete_yuid(self, yuid):
        """Drop a YUID that has no members left. Refuses while any remain."""
        ikey = self._manage_key_in(yuid)
        with self._cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {self.table} WHERE yuid = %s", (ikey,))
            n = cur.fetchone()[0]
            if n:
                raise ValueError(f"delete_yuid({yuid}): {n} real members remain")
            cur.execute(f"DELETE FROM {self.yuid_table} WHERE yuid = %s", (ikey,))
            return cur.rowcount > 0

    # ------------------------------------------------------------ maintenance

    def dead_tuples(self):
        """(live, dead) for the map's two tables, from the stats collector."""
        out = {}
        try:
            with self._cursor() as cur:
                cur.execute(
                    "SELECT relname, n_live_tup, n_dead_tup, last_autovacuum "
                    "FROM pg_stat_user_tables WHERE relname = ANY(%s)",
                    ([self.table, self.yuid_table],))
                for relname, live, dead, last in cur.fetchall():
                    out[relname] = (live or 0, dead or 0, last)
        except Exception as e:
            logger.error(f"could not read table stats: {e}")
        return out

    @staticmethod
    def _vacuum_opts(analyze, freeze):
        """The option list for VACUUM, including the trailing space.

        Empty when both are off, because `VACUUM () idmap` is a syntax error
        where `VACUUM idmap` is the plain vacuum that was asked for."""
        opts = ", ".join(o for o, on in (("ANALYZE", analyze),
                                         ("FREEZE", freeze)) if on)
        return f"({opts}) " if opts else ""

    # (yuid, uri) rather than (yuid): see ensure_covering_indexes(). Named
    # for the table as INDEXES names it: index names are per schema, so a
    # fixed name would be another map's index (the master's, beside a
    # subsidiary or idmap_sam) and IF NOT EXISTS would skip the build.
    @property
    def covering_yuid_index(self):
        return f"{self.table}_yuid_uri_idx"

    def index_sizes(self):
        """{index name: bytes} for the map's two tables."""
        out = {}
        with self._cursor() as cur:
            cur.execute(
                "SELECT i.relname, pg_relation_size(i.oid) FROM pg_index x "
                "JOIN pg_class i ON i.oid = x.indexrelid "
                "JOIN pg_class t ON t.oid = x.indrelid "
                "WHERE t.relname = ANY(%s)",
                ([self.table, self.yuid_table],))
            for name, size in cur.fetchall():
                out[name] = size
        return out

    def ensure_covering_indexes(self, drop_old=True, report=True):
        """Make get_cluster()'s member scan index-only. DDL, so it is its own
        command rather than part of optimize().

        get_cluster runs the "cluster" prepared statement, which resolves the
        forward pointer in a subselect and then scans the class it points at.
        That outer scan reads `uri` for every member of the cluster, and
        {idmap}_yuid_idx indexes `yuid` alone -- so each member costs a
        random heap fetch on top of the btree descent. Measured over a merge
        of 100.7M records: 3.84ms per call, 107 of the phase's 299 worker
        hours, with the workers 54% off-cpu waiting for exactly this.

        An index on (yuid, uri) answers the whole scan from the index. It
        replaces the single-column one rather than joining it -- every query
        that used (yuid) can use (yuid, uri) as its leading column -- so the
        cost is the extra `uri` in the leaf pages, not a second index.

        CONCURRENTLY, because merge holds ACCESS SHARE on this table for as
        long as it runs and a plain CREATE INDEX would queue behind it (and
        then block it). CONCURRENTLY cannot run inside a transaction, which
        _maintenance() already arranges, and it still waits on anything
        holding SHARE UPDATE EXCLUSIVE -- an anti-wraparound autovacuum will
        not yield to it, so check pg_stat_progress_vacuum first.

        Index-only scans only skip the heap for pages the visibility map
        marks all-visible, which is what optimize()'s FREEZE sets. Running
        this without having frozen the map buys much less than it looks.
        """
        if not self.conn.autocommit:
            # CONCURRENTLY cannot run inside a transaction, and this class
            # keeps the shared connection in autocommit precisely so that
            # statements like this one work. Refuse rather than silently
            # taking the lock a plain CREATE INDEX would.
            raise RuntimeError("idmap connection is not in autocommit; "
                               "CREATE INDEX CONCURRENTLY cannot run")
        before = self.index_sizes() if report else {}
        old = f"{self.table}_yuid_idx"
        new = self.covering_yuid_index
        if report:
            for name, size in sorted(before.items()):
                logger.info(f"{name}: {_fmt_bytes(size)}")
        if new in before:
            logger.warning(f"{new} already exists")
        else:
            start = time.time()
            logger.info(f"CREATE INDEX CONCURRENTLY {new} -- this takes a while")
            with self._cursor() as cur:
                cur.execute(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {new} "
                            f"ON {self.table} (yuid, uri)")
            logger.info(f"built {new} in {time.time() - start:.0f}s")
        now = self.index_sizes() if drop_old else {}
        if drop_old and old in now and new not in now:
            # the new index is not on this table (CREATE ... IF NOT EXISTS
            # skips when the name is taken anywhere in the schema): keep the
            # only yuid index it has
            logger.warning(f"{new} is not on {self.table}; keeping {old}")
        elif drop_old and old in now:
            # After the new one is valid, never before: dropping first would
            # leave the yuid lookup on a sequential scan if the build failed.
            with self._cursor() as cur:
                cur.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {old}")
            logger.info(f"dropped {old}, {_fmt_bytes(before.get(old, 0))} returned")
        elif not drop_old:
            logger.warning(f"keeping {old} -- drop it once plans have moved over")
        if report:
            for name, size in sorted(self.index_sizes().items()):
                logger.info(f"{name}: {_fmt_bytes(size)}")
        return True

    def optimize(self, analyze=True, freeze=True, report=True):
        """VACUUM the map. Nothing else will.

        The table carries no storage parameters, and autovacuum's default 20%
        scale factor means a 50M-row map needs ~10M dead tuples before it
        fires. Sampled mid-build: **5.1M dead, 9.1%, autovacuums = 0** -- it
        had never run, and on the defaults it never would.

        Every build adds a fresh crop, because assign_bulk() is
        INSERT ... ON CONFLICT DO UPDATE and leaves a dead tuple for every
        member whose row it moves. Identify does not notice; it is the phase
        doing the writing. Merge notices, because it probes {table}_pkey
        (5.9GB on the live map) and its yuid index (3.2GB) tens of millions
        of times, and a
        9% bloated index is 9% more pages to walk and 9% less of the working
        set fitting in shared_buffers.

        So this runs at the end of lux identify
        (process/phases/identify.vacuum_idmap) -- the one writer -- and from
        lux pg-maintain --vacuum, and the map reaches merge clean.

        FREEZE is the other half, and it is about when the work happens
        rather than how much of it there is. Without it a vacuum can only
        advance relfrozenxid to the current XID minus vacuum_freeze_min_age
        (50M on the defaults), so the map keeps ageing towards
        autovacuum_freeze_max_age and eventually trips a *forced*
        anti-wraparound autovacuum. That one picks its own moment, and unlike
        an ordinary autovacuum it will not cancel itself to let anything
        through: observed on idmap_mds_changes, 1h33m holding
        SHARE UPDATE EXCLUSIVE, with a CREATE INDEX (ShareLock) queued behind
        it and every write to the table it had already locked queued behind
        that. Freezing here, at the one point in the build where the map has
        just been rewritten and nothing else needs it, is what keeps that
        from landing mid-merge.

        The first FREEZE reads the whole table instead of skipping
        all-visible pages, so it costs more than the vacuum before it did.
        Later ones do not: freezing is what sets the visibility map in the
        first place.

        What it cannot do is give space back: VACUUM marks dead tuples
        reusable and leaves the files the size they grew to, and it does not
        shrink an index at all. A map that has been accumulating across many
        builds wants one `REINDEX TABLE CONCURRENTLY <table>;` before this
        starts holding the line.
        """
        before = self.dead_tuples() if report else {}
        if report:
            for name, (live, dead, last) in sorted(before.items()):
                pct = dead / (live + dead) * 100 if (live + dead) else 0
                logger.info(f"{name}: {live:,} live, {dead:,} dead ({pct:.1f}%)"
                      + ("" if last else ", never autovacuumed"))
        opts = self._vacuum_opts(analyze, freeze)
        for name in (self.table, self.yuid_table):
            start = time.time()
            try:
                # the shared connection is in autocommit, which VACUUM needs
                with self._cursor() as cur:
                    cur.execute(f"VACUUM {opts}{name}")
            except Exception as e:
                logger.error(f"could not vacuum {name}: {e}")
                continue
            if report:
                logger.info(f"vacuumed {name} in {time.time() - start:.0f}s")
        return before

    # ---------------------------------------------------------- update tokens

    def has_update_token(self, key):
        """Whether the YUID is current: registered by this build, or seen by
        the last identify (`missing_since` unset). The subsidiary map asks
        this when it copies a class in."""
        ikey = self._manage_key_in(key)
        return self._run("token_is", (ikey, self.update_token)).fetchone() is not None

    def has_update_token_multi(self, keys, chunk=1000):
        """`has_update_token` for many YUIDs: the set of `keys` that are
        current, one statement per chunk. The subsidiary map asks this
        for a whole batch of classes as it copies them in, rather than a
        round trip per class."""
        by_ikey = {self._manage_key_in(k): k for k in keys}
        ikeys = list(by_ikey)
        out = set()
        for i in range(0, len(ikeys), chunk):
            with self._cursor() as cur:
                cur.execute(f"SELECT yuid FROM {self.yuid_table} WHERE yuid = ANY(%s) "
                            f"AND (token = %s OR {PRESENCE_COLUMN} IS NULL)",
                            (ikeys[i:i + chunk], self.update_token))
                out.update(by_ikey[r[0]] for r in cur.fetchall())
        return out

    def add_update_token(self, key):
        """Mark a YUID as seen: register it under this build's token if it is
        new, else clear its `missing_since`."""
        ikey = self._manage_key_in(key)
        # The WHERE in the prepared statement matters more than it looks: a
        # current YUID needs no write at all, and without it each call is
        # an UPDATE that writes a new row version and leaves a dead one.
        self._run("token_set", (ikey, self.update_token))

    # -------------------------------------------------------------- lifecycle

    def commit(self):
        # autocommit: every write has already landed
        pass

    @_changes_members
    def clear(self):
        with self._cursor() as cur:
            cur.execute(f"TRUNCATE {self.table}, {self.yuid_table}")
        self.memory_cache.clear()

    # --------------------------------------------------- backup and restore
    # (lux_pipeline.storage.backup). Natively both tables are COPYed in one
    # snapshot; the portable form is members plus the YUID registry, so the
    # tokens and the minted YUIDs without members come through.

    def _own_connection(self):
        return psycopg2.connect(**self._conn_kw)

    def backup(self, dest_dir, stem, progress=null_progress):
        conn = self._own_connection()
        try:
            return pg_copy_out(conn, [self.table, self.yuid_table], dest_dir, stem, progress)
        finally:
            conn.close()

    def change_marker(self):
        """What the two tables have been through, as Postgres counts it:
        ``{table: {"oid", "filenode", "ins", "upd", "del"}}`` from
        ``pg_stat_all_tables`` and ``pg_class``. Any write to either table
        changes it, at no cost to the writes: an INSERT, UPDATE or DELETE
        moves a counter, a TRUNCATE, ``restore`` or VACUUM FULL gives the
        table a new file node, dropping and making it again a new oid. So
        the marker read as a backup starts, compared with one read later,
        says whether the idmap may have changed since (the idmap backup
        upload, `process.base.uploader.IdmapBackupUploader`). It errs only
        towards "changed": a statistics reset (``pg_stat_reset``, a crash)
        or a VACUUM FULL changes it with nothing written. A table missing
        is absent."""
        conn = self._own_connection()
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                # the statistics are a snapshot per transaction otherwise
                cur.execute("SELECT pg_stat_clear_snapshot()")
                cur.execute(
                    "SELECT c.relname, c.oid::bigint, pg_relation_filenode(c.oid)::bigint, "
                    "COALESCE(s.n_tup_ins, 0), COALESCE(s.n_tup_upd, 0), COALESCE(s.n_tup_del, 0) "
                    "FROM pg_class c LEFT JOIN pg_stat_all_tables s ON s.relid = c.oid "
                    "WHERE c.oid IN (to_regclass(%s), to_regclass(%s)) ORDER BY c.relname",
                    (self.table, self.yuid_table))
                rows = cur.fetchall()
        finally:
            conn.close()
        return {name: {"oid": oid, "filenode": node, "ins": ins, "upd": upd, "del": dele}
                for name, oid, node, ins, upd, dele in rows}

    @_changes_members
    def restore(self, src_dir, entry, progress=null_progress):
        """Both tables replaced in one transaction, indexes rebuilt as they
        were. The update token file is not touched."""
        conn = self._own_connection()
        try:
            n = pg_copy_in(conn, [self.table, self.yuid_table], src_dir, entry, progress)
        finally:
            conn.close()
        self.memory_cache.clear()
        return n

    def backup_size(self):
        conn = self._own_connection()
        try:
            return pg_size(conn, [self.table, self.yuid_table])
        finally:
            conn.close()

    def iter_members(self):
        """``(uri, yuid)`` for every member, full forms."""
        with self._streaming(f"idmap_members_{id(self) & 0xffff:x}") as cur:
            cur.execute(f"SELECT uri, yuid FROM {self.table}")
            for uri, yuid in cur:
                yield self._manage_key_out(uri), self._manage_value_out(yuid)

    def iter_yuid_registry(self):
        """``(yuid, token, minted, missing_since)`` for every minted YUID,
        full form."""
        with self._streaming(f"idmap_yuids_{id(self) & 0xffff:x}") as cur:
            cur.execute(f"SELECT yuid, token, minted, {PRESENCE_COLUMN} FROM {self.yuid_table}")
            for yuid, token, minted, missing in cur:
                yield (self._manage_value_out(yuid), token,
                       minted.isoformat() if minted is not None else None, missing)

    @_changes_members
    def load_portable(self, members, registry, progress=null_progress):
        """Replace both tables from a portable backup, in one transaction
        with the indexes rebuilt after the COPY; the member count. Registry
        rows are ``(yuid, token, minted)`` or with ``missing_since`` as a
        fourth element (a backup from before the column has none)."""
        counts = {"members": 0}

        def registry_lines():
            for yuid, token, minted, *rest in registry:
                missing = rest[0] if rest else None
                yield (f"{copy_text(self._manage_value_in(yuid))}\t{copy_text(token)}\t"
                       f"{copy_text(minted)}\t{copy_text(missing)}\n")

        def member_lines():
            for uri, yuid in members:
                counts["members"] += 1
                if not counts["members"] % 10000:
                    progress(advance=10000)
                yield f"{copy_text(self._manage_key_in(uri))}\t{copy_text(self._manage_value_in(yuid))}\n"

        conn = self._own_connection()
        try:
            pg_load(conn, [(self.yuid_table, ["yuid", "token", "minted", PRESENCE_COLUMN],
                            LineReader(registry_lines())),
                           (self.table, ["uri", "yuid"], LineReader(member_lines()))])
        finally:
            conn.close()
        progress(advance=counts["members"] % 10000)
        self.memory_cache.clear()
        return counts["members"]

    def _export_state(self):
        state = {}
        with self._streaming("idmap_export") as cur:
            cur.execute(f"SELECT uri, yuid FROM {self.table}")
            for uri, yuid in cur:
                state[self._manage_key_out(uri)] = self._manage_value_out(yuid)
        return state

    @_changes_members
    def _import_state(self, state):
        self.clear()
        with self._cursor() as cur:
            rows = [(self._manage_key_in(k), self._manage_value_in(v)) for (k, v) in state.items()]
            psycopg2.extras.execute_values(
                cur, f"INSERT INTO {self.yuid_table} (yuid) VALUES %s ON CONFLICT DO NOTHING",
                [(v,) for v in {r[1] for r in rows}])
            # Needs no guard either: clear() above truncated the table, so
            # nothing can conflict.
            psycopg2.extras.execute_values(
                cur, f"INSERT INTO {self.table} (uri, yuid) VALUES %s "
                     f"ON CONFLICT (uri) DO UPDATE SET yuid = EXCLUDED.yuid", rows)

    # ------------------------------------------------------------ dict facade

    def __getitem__(self, key):
        return self.get(key)

    def __setitem__(self, key, value):
        return self.set(key, value)

    def __delitem__(self, key):
        return self.delete(key)

    def __contains__(self, key):
        return self.has_item(key)


# A queue table, not a store: every reference is inserted, updated by later
# merges, then deleted when claimed. Postgres leaves a dead tuple behind each
# time, and the claim is a LIMIT scan -- so once the queue drains, that scan
# walks the whole corpse pile to find nothing. Measured on a 400k-reference
# queue drained with autovacuum off: a poll costs 1.1ms bloated against 0.1ms
# after a VACUUM, and it scales with the bloat, not the backlog.
#
# So: tell autovacuum this table is not a normal one. Vacuum at 2% dead rather
# than 20%, don't wait for a large absolute threshold, and don't throttle
# (cost_delay 0). fillfactor leaves room on the page for merge_refs' updates
# to stay HOT, which keeps them out of the index entirely.
#
# Applied in the CREATE, not as an ALTER on every instantiation: 24 workers
# issuing DDL against the same table at startup is its own problem. Existing
# tables need the ALTER once -- see docs/idmap-migration.md.
REF_STORAGE = """fillfactor = 70,
    autovacuum_enabled = true,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 5000,
    autovacuum_vacuum_cost_delay = 0,
    autovacuum_analyze_scale_factor = 0.05"""

REF_SCHEMA = """
CREATE TABLE IF NOT EXISTS {table} (
    uri    TEXT PRIMARY KEY,
    dist   INTEGER,
    ctype  TEXT,
    claimed BOOLEAN
) WITH (""" + REF_STORAGE + """);
"""

# The queue's claim order (ReferenceMap.popitems): nearest first, then by
# URI, so a claim can carry on from where the last one ended.
REF_CLAIM_INDEX = "{table}_dist_uri_idx"
# Set on a reference while the worker that claimed it is processing it; not
# indexed, so setting it is a HOT update (REF_STORAGE's fillfactor).
REF_CLAIMED = "claimed"


class ReferenceMap(object):
    """The reference queue and distance map, on postgres.

    Same interface as storage.idmap.redis.ReferenceMap: a URI maps to a small
    record of fields -- `dist` (how far this reference is from a record being
    processed) and `type` -- and workers claim references off it to process.
    Two instances are configured, all_refs and done_refs.

    The two operations that made the redis version interesting both collapse
    into single statements here:

    *   MERGE_REF_LUA -- dist becomes min(existing, new), type is set only if
        not already set -- is one INSERT ... ON CONFLICT with least() and
        coalesce(). Atomic per row, and a whole record's references go in one
        statement instead of one script call each.

    *   POP_REF_LUA -- read-and-delete so exactly one worker gets a reference
        -- is DELETE ... FOR UPDATE SKIP LOCKED RETURNING, the standard
        postgres work queue (on a queue prepared for it, an UPDATE marking
        the rows `claimed` instead, and the delete once they are done:
        popitems, finish_claims). No SCAN cursor to carry between calls, no window
        for a concurrent merge to slip a shorter distance into a row that is
        about to vanish, and workers step over each other's claims rather than
        queueing behind them.

    Reconcile is the one phase where many workers write the *same* rows, which
    is why every statement here commits on its own: locks live microseconds, so
    contention degrades to a brief wait instead of a deadlock. Same reasoning
    as the comment in process/phases/reconcile.py about not deferring commits.
    """

    def __init__(self, config):
        self.configs = config["all_configs"]
        self.table = config.get("tableName") or config["name"]
        self._conn_kw = _connect_kwargs(config, self.configs)
        # Both reference maps share one connection per process, kept apart
        # from the identity map's so their synchronous_commit = off does not
        # leak onto it -- unless the server already has it off or the map
        # config sets "asyncCommit": false, when they share the identity
        # map's connection instead (_refs_connection).
        self.conn = _refs_connection(self._conn_kw, config)
        with self.conn.cursor() as cur:
            cur.execute(REF_SCHEMA.format(table=self.table))
        # where this process's next claim starts: (dist, uri) of the last
        # reference it claimed, None for the beginning (popitems)
        self._claim_after = None
        self._claim_index = None
        # True when a claim marks its rows rather than deleting them
        # (popitems, finish_claims): needs the index and the column
        self._marking = None

    def prepare_queue(self):
        """Make sure the claim index and the `claimed` column are there, on
        the map used as the queue (`ReferenceManager` calls it on all_refs,
        never done_refs, whose distance updates would stop being HOT). Made
        only on an empty table: every build clears the queue first, and
        building the index under a full one would hold every worker's
        inserts. True when the index is there; without it `popitems` claims
        the old way and says so once. `marks_claims` says whether claims
        are marked (both there)."""
        index = REF_CLAIM_INDEX.format(table=self.table)
        there, column = self._has_claim_index(), self._has_claimed_column()
        if not (there and column):
            with self.conn.cursor() as cur:
                cur.execute(f"SELECT NOT EXISTS (SELECT 1 FROM {self.table})")
                empty = cur.fetchone()[0]
                if empty and not column:
                    try:
                        cur.execute(f"ALTER TABLE {self.table} "
                                    f"ADD COLUMN IF NOT EXISTS {REF_CLAIMED} BOOLEAN")
                    except psycopg2.errors.DuplicateColumn:
                        pass
                if empty and not there:
                    try:
                        cur.execute(f"CREATE INDEX IF NOT EXISTS {index} "
                                    f"ON {self.table} (dist, uri)")
                    except (psycopg2.errors.UniqueViolation,
                            psycopg2.errors.DuplicateTable):
                        # another worker made it in the same moment
                        pass
                if empty:
                    there, column = self._has_claim_index(), self._has_claimed_column()
        self._claim_index = there
        self._marking = there and column
        if not self._claim_index:
            logger.warning(f"{self.table}: no {index} index and the queue is not empty; "
                           f"claiming by sequential scan, which slows as the queue "
                           f"drains (lux clear --refs, and the next reconcile makes it)")
        return self._claim_index

    @property
    def marks_claims(self):
        """Whether a claim marks its rows `claimed` and leaves them in the
        queue until `finish_claims` (ReferenceManager then batches did_ref
        through `mark_done`)."""
        self._queue_state()
        return bool(self._marking)

    def _queue_state(self):
        """What this table has, found once: maps nobody prepared (done_refs,
        a process that only claims) use what is there and make nothing."""
        if getattr(self, "_claim_index", None) is None:
            self._claim_index = self._has_claim_index()
        if getattr(self, "_marking", None) is None:
            self._marking = self._claim_index and self._has_claimed_column()

    def _marks(self):
        """Whether claims are marked, as far as this process has found out
        (prepare_queue, popitems); never asks the database."""
        return getattr(self, "_marking", None) is True

    def _has_claim_index(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)",
                        (REF_CLAIM_INDEX.format(table=self.table),))
            return cur.fetchone()[0] is not None

    def _has_claimed_column(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = "
                        "to_regclass(%s) AND attname = %s AND NOT attisdropped)",
                        (self.table, REF_CLAIMED))
            return bool(cur.fetchone()[0])

    def shutdown(self):
        # shared connection: left open deliberately, see _connect()
        self.conn = None

    # The redis backend leaves its prefix maps empty for this class, so these
    # are identity functions there too. Kept so callers that reach for them
    # keep working.
    def _manage_key_in(self, key):
        return key

    _manage_key_out = _manage_key_in

    def _manage_value_in(self, value):
        return str(value) if isinstance(value, int) else value

    def _manage_value_out(self, value):
        if isinstance(value, str) and value.isnumeric():
            return int(value)
        return value

    @staticmethod
    def _fields(dist, ctype):
        """What a caller sees: dist as an int, type as a string.

        Matches the redis backend, where _manage_value_out turns a numeric
        string back into an int and everything else stays a string."""
        out = {}
        if dist is not None:
            out["dist"] = int(dist)
        if ctype is not None:
            out["type"] = ctype
        return out

    # ------------------------------------------------------------- the merge

    def merge_refs(self, items, chunk=1000):
        """Record many (key, dist, ctype) references at once.

        least() is the Lua's `if existing > new`; coalesce() is its HSETNX.
        An absent type is stored as the empty string rather than NULL on
        purpose: redis HSETNXs `ctype or ""`, so a reference first seen without
        a type keeps the empty one, and coalesce() only reproduces that if the
        stored value is non-NULL.

        Rows repeated within a batch are folded first -- ON CONFLICT DO UPDATE
        cannot touch the same row twice in one statement, and one record can
        reference the same URI at two distances.

        Then sorted, which is what stops 24 workers deadlocking. ON CONFLICT
        takes a row lock on each conflicting row in the order the VALUES list
        gives them, so two workers whose batches overlap in opposite orders
        each hold a row the other wants. Reference walks produce arbitrary
        order, so this is not rare: unsorted, 575 of 600 overlapping merges
        deadlocked in a 24-worker test. Sorted, every transaction takes its
        locks in the same global order and a cycle cannot form."""
        items = list(items)
        if not items:
            return
        folded = {}
        for (key, dist, ctype) in items:
            d = int(dist)
            prev = folded.get(key)
            if prev is None:
                folded[key] = (d, ctype or "")
            else:
                folded[key] = (min(prev[0], d), prev[1] or ctype or "")
        rows = sorted((k, d, c) for k, (d, c) in folded.items())
        # The WHERE is what stops a no-op merge rewriting the row. Without it
        # every re-sighting of an already-known reference writes a new tuple
        # version and leaves a dead one, which on a converging reference graph
        # is most of them -- and each rewrite holds a row lock that 23 other
        # workers queue behind. Callers filter too (resolve_refs), but two
        # workers can still decide to write the same unchanged row at once.
        # Marking claims: a reference found nearer than the distance it was
        # claimed at is let go, so it is claimed again at the new one (the
        # claimer's finish_claims then leaves the row, its distance changed).
        # Known once prepare_queue has run, as it has on the queue any
        # worker merges into (ReferenceManager).
        unclaim = (f", {REF_CLAIMED} = CASE WHEN {self.table}.dist IS NULL "
                   f"OR EXCLUDED.dist < {self.table}.dist THEN NULL "
                   f"ELSE {self.table}.{REF_CLAIMED} END") if self._marks() else ""
        sql = (f"INSERT INTO {self.table} (uri, dist, ctype) VALUES %s "
               f"ON CONFLICT (uri) DO UPDATE SET "
               f"dist = least({self.table}.dist, EXCLUDED.dist), "
               f"ctype = coalesce({self.table}.ctype, EXCLUDED.ctype)"
               f"{unclaim} "
               f"WHERE {self.table}.dist IS DISTINCT FROM "
               f"       least({self.table}.dist, EXCLUDED.dist) "
               f"   OR {self.table}.ctype IS DISTINCT FROM "
               f"       coalesce({self.table}.ctype, EXCLUDED.ctype)")
        for i in range(0, len(rows), chunk):
            page = rows[i:i + chunk]
            # Sorting removes the cycles this statement can cause on its own;
            # a concurrent set() or delete_multi() can still make one, so a
            # deadlock is retried rather than thrown at the phase. Safe to
            # replay: least()/coalesce() make the batch idempotent.
            for attempt in range(DEADLOCK_RETRIES):
                try:
                    with self.conn.cursor() as cur:
                        psycopg2.extras.execute_values(cur, sql, page, page_size=chunk)
                    break
                except psycopg2.errors.DeadlockDetected:
                    if attempt == DEADLOCK_RETRIES - 1:
                        logger.error(f"{self.table}: deadlocked {DEADLOCK_RETRIES} times "
                              f"merging {len(page)} references")
                        raise
                    time.sleep(DEADLOCK_BACKOFF * (attempt + 1) * (0.5 + random.random()))

    def merge_ref(self, key, dist, ctype=""):
        self.merge_refs([(key, dist, ctype)])

    # ------------------------------------------------------------- the claim

    def popitems(self, count=100):
        """Claim up to `count` references. Exactly one worker gets each.

        Returns [(key, {field: value}), ...]; an empty list means the map is
        empty, which is what ends the caller's loop. Unlike the redis version
        this is exact rather than approximate -- LIMIT is a limit, where SCAN's
        COUNT was a hint that could overshoot.

        Nearest first, through the (dist, uri) index, from where this
        process's last claim ended; past the last reference, back to the
        beginning, and empty only when that finds nothing too. The claim
        this replaced (``SELECT uri ... LIMIT n`` with no order) was a
        sequential scan from the start of the table every time, over every
        row claimed so far that vacuum had not yet removed: as the queue
        drained it took longer per claim, to 39% of the 2026-12-19
        production refs phase (120 ms a claim on average) with Postgres on
        14 cores. (Locally it can look flat: a table bigger than a quarter
        of shared_buffers gets synchronized scans, each starting where the
        last stopped; production's shared_buffers is large enough that its
        queue never does.) Here each claim starts where the last one stopped, so a
        claimed row is passed at most once a lap, and the order still
        follows distance, as the table's insertion order roughly did."""
        if count <= 0:
            return []
        # only the queue's owner makes the index (prepare_queue); any other
        # map claimed from uses it if it is there
        self._queue_state()
        if not self._claim_index:
            return self._popitems_unordered(count)
        got = self._claim_from(self._claim_after, count)
        if not got and self._claim_after is not None:
            # past the end: references added behind the cursor are next
            self._claim_after = None
            got = self._claim_from(None, count)
        return got

    def _claim_from(self, after, count):
        t = self.table
        conds = []
        if after is not None:
            conds.append("(dist, uri) > (%s, %s)")
        if self._marks():
            conds.append(f"{REF_CLAIMED} IS NOT TRUE")
        where = f"WHERE {' AND '.join(conds)} " if conds else ""
        params = (*after, count) if after is not None else (count,)
        # Marking leaves the row in the queue until finish_claims, so a
        # worker that finds the reference again meanwhile sees it there and
        # does not queue it as new; deleting it here let it be claimed and
        # done twice.
        take = (f"UPDATE {t} SET {REF_CLAIMED} = true FROM c WHERE {t}.uri = c.uri "
                f"RETURNING {t}.uri, {t}.dist, {t}.ctype, "
                if self._marks() else
                f"DELETE FROM {t} WHERE uri IN (SELECT uri FROM c) "
                f"RETURNING uri, dist, ctype, ")
        # the last row in claim order comes back with every row: python's
        # string order is not the database's collation, so the cursor is
        # taken from postgres rather than worked out here
        with self.conn.cursor() as cur:
            cur.execute(
                f"WITH c AS (SELECT dist, uri FROM {t} {where}"
                f"ORDER BY dist, uri LIMIT %s FOR UPDATE SKIP LOCKED), "
                f"last AS (SELECT dist, uri FROM c ORDER BY dist DESC, uri DESC LIMIT 1) "
                f"{take}(SELECT dist FROM last), (SELECT uri FROM last)",
                params)
            rows = cur.fetchall()
        if rows:
            last_dist, last_uri = rows[0][3], rows[0][4]
            # a reference with no distance sorts last and cannot be compared
            # past: start over after it
            self._claim_after = (last_dist, last_uri) if last_dist is not None else None
        return [(uri, self._fields(dist, ctype)) for (uri, dist, ctype, _, _) in rows]

    def _popitems_unordered(self, count):
        """The claim without the index: any `count` rows."""
        with self.conn.cursor() as cur:
            cur.execute(
                f"DELETE FROM {self.table} WHERE uri IN ("
                f"  SELECT uri FROM {self.table} LIMIT %s FOR UPDATE SKIP LOCKED"
                f") RETURNING uri, dist, ctype", (count,))
            return [(uri, self._fields(dist, ctype)) for (uri, dist, ctype) in cur.fetchall()]

    def popitem(self):
        got = self.popitems(1)
        return got[0] if got else None

    def finish_claims(self, items, chunk=1000):
        """Take out of the queue the references this process claimed and is
        finished with, `[(uri, dist claimed at)]`, done or not: each row
        still claimed at that distance. One found nearer meanwhile has been
        let go (merge_refs) and stays, to be claimed again there. Locked in
        URI order, as merge_refs and delete_multi lock, so the three cannot
        deadlock each other; a deadlock with anything else is retried.
        Returns how many rows went."""
        rows = sorted(set(items), key=lambda r: r[0])
        t = self.table
        sql = (f"DELETE FROM {t} WHERE uri IN ("
               f"SELECT a.uri FROM {t} a "
               f"JOIN unnest(%s::text[], %s::int[]) AS h(uri, dist) ON a.uri = h.uri "
               f"WHERE a.{REF_CLAIMED} AND a.dist IS NOT DISTINCT FROM h.dist "
               f"ORDER BY a.uri FOR UPDATE OF a)")
        gone = 0
        for i in range(0, len(rows), chunk):
            page = rows[i:i + chunk]
            gone += self._retrying(sql, ([u for u, _ in page], [d for _, d in page]),
                                   f"finishing {len(page)} claimed references")
        return gone

    def mark_done(self, items, chunk=1000):
        """Record references as done, `[(uri, dist)]`, in one statement: the
        batched did_ref. The distance kept is the nearest: two workers can
        each have done a reference, at different distances, when it was
        found nearer while the first had it, and the farther one may finish
        last."""
        folded = {}
        for (uri, dist) in items:
            d = None if dist is None else int(dist)
            prev = folded.get(uri)
            folded[uri] = d if prev is None else (prev if d is None else min(prev, d))
        rows = sorted(folded.items())
        t = self.table
        sql = (f"INSERT INTO {t} (uri, dist) "
               f"SELECT uri, dist FROM unnest(%s::text[], %s::int[]) AS h(uri, dist) "
               f"ORDER BY uri "
               f"ON CONFLICT (uri) DO UPDATE SET dist = least({t}.dist, EXCLUDED.dist) "
               f"WHERE {t}.dist IS DISTINCT FROM least({t}.dist, EXCLUDED.dist)")
        for i in range(0, len(rows), chunk):
            page = rows[i:i + chunk]
            self._retrying(sql, ([u for u, _ in page], [d for _, d in page]),
                           f"marking {len(page)} references done")

    def release_claims(self):
        """Let go of every claimed reference: the claims a worker that
        stopped left behind, which nothing else would let go. Only while no
        worker is running (ReconcileManager, before the workers start).
        Returns how many."""
        self._queue_state()
        if not self._marking:
            return 0
        with self.conn.cursor() as cur:
            cur.execute(f"UPDATE {self.table} SET {REF_CLAIMED} = NULL WHERE {REF_CLAIMED}")
            return cur.rowcount

    def _retrying(self, sql, params, what):
        """One statement, retried on a deadlock as merge_refs retries.
        Returns its row count."""
        for attempt in range(DEADLOCK_RETRIES):
            try:
                with self.conn.cursor() as cur:
                    cur.execute(sql, params)
                    return cur.rowcount
            except psycopg2.errors.DeadlockDetected:
                if attempt == DEADLOCK_RETRIES - 1:
                    logger.error(f"{self.table}: deadlocked {DEADLOCK_RETRIES} times {what}")
                    raise
                time.sleep(DEADLOCK_BACKOFF * (attempt + 1) * (0.5 + random.random()))

    # -------------------------------------------------------------- the rest

    def get_multi(self, keys, chunk=1000):
        """{key: {field: value}} for the keys that exist."""
        keys = list(keys)
        out = {}
        for i in range(0, len(keys), chunk):
            batch = keys[i:i + chunk]
            with self.conn.cursor() as cur:
                cur.execute(f"SELECT uri, dist, ctype FROM {self.table} WHERE uri = ANY(%s)",
                            (batch,))
                for (uri, dist, ctype) in cur.fetchall():
                    out[uri] = self._fields(dist, ctype)
        return out

    def get_multi_pair(self, other, keys, chunk=1000):
        """Look this map and `other` up in one round trip instead of two.

        resolve_refs asks the same question of all_refs and done_refs for
        every record. Sampled during a run-3 reconcile, those two SELECTs were
        **16.3% and 10.3% of everything postgres was doing** -- second only to
        the record-cache INSERT. The ratio is the tell: done_refs is empty for
        the whole of the main loop (did_ref only runs in the references loop),
        so its 10.3% is almost entirely the round trip rather than the lookup,
        and merging the two statements is what removes it.

        Returns (mine, theirs), each in get_multi()'s shape.

        The key array crosses twice, once per branch. That is deliberate and
        not the mistake PooledCache.set() used to make: there it was a ~50KB
        jsonb document parsed into jsonb twice, 43.6M times; here it is one
        record's references -- tens of short URIs, a couple of KB -- against a
        round trip worth ~227us in this phase. A CTE would send it once at the
        cost of giving the planner a semi-join instead of two index scans it
        already handles well.
        """
        if other.conn is not self.conn:
            # different servers, or session settings that made _refs_connection
            # keep them apart: no single statement can span them
            return self.get_multi(keys, chunk), other.get_multi(keys, chunk)
        keys = list(keys)
        mine, theirs = {}, {}
        sql = (f"SELECT 0 AS src, uri, dist, ctype FROM {self.table} "
               f"WHERE uri = ANY(%s) "
               f"UNION ALL "
               f"SELECT 1, uri, dist, ctype FROM {other.table} "
               f"WHERE uri = ANY(%s)")
        for i in range(0, len(keys), chunk):
            batch = keys[i:i + chunk]
            with self.conn.cursor() as cur:
                cur.execute(sql, (batch, batch))
                for (src, uri, dist, ctype) in cur.fetchall():
                    (mine if src == 0 else theirs)[uri] = self._fields(dist, ctype)
        return mine, theirs

    def get(self, key):
        """A plain dict, where the redis backend returns a lazy reference into
        redis whose every field read was another round trip."""
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT dist, ctype FROM {self.table} WHERE uri = %s", (key,))
            row = cur.fetchone()
        return self._fields(row[0], row[1]) if row else None

    def set(self, key, value):
        """Write the fields given, leaving the others alone.

        The redis version issues an HSET per field, so `refs[uri] = {"dist":
        2}` updates the distance and leaves any existing type intact -- which
        is exactly what write_done_refs() relies on. A whole-row upsert here
        would blank the type instead, so the coalesce keeps whatever is
        already stored for a field this call did not mention. Not a merge:
        a provided dist replaces rather than being minimised, which is
        merge_refs()' job."""
        # accepts a dict or anything with .items(), as the redis version did
        fields = value if isinstance(value, dict) else dict(value.items())
        unknown = set(fields) - {"dist", "type"}
        if unknown:
            raise ValueError(f"{self.table} has columns for dist and type, not {sorted(unknown)}")
        dist = fields.get("dist")
        with self.conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO {self.table} (uri, dist, ctype) VALUES (%s, %s, %s) "
                f"ON CONFLICT (uri) DO UPDATE SET "
                f"dist  = coalesce(EXCLUDED.dist, {self.table}.dist), "
                f"ctype = coalesce(EXCLUDED.ctype, {self.table}.ctype)",
                (key, None if dist is None else int(dist), fields.get("type")))

    def update(self, values):
        for (k, v) in values.items():
            self.set(k, v)

    def delete_multi(self, keys, chunk=1000):
        # sorted for the same reason merge_refs sorts: consistent lock order
        keys = sorted(set(keys))
        for i in range(0, len(keys), chunk):
            with self.conn.cursor() as cur:
                cur.execute(f"DELETE FROM {self.table} WHERE uri = ANY(%s)", (keys[i:i + chunk],))

    def delete(self, key):
        with self.conn.cursor() as cur:
            cur.execute(f"DELETE FROM {self.table} WHERE uri = %s", (key,))

    def has_item(self, key):
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT 1 FROM {self.table} WHERE uri = %s", (key,))
            return cur.fetchone() is not None

    def iter_items(self, chunk=1000):
        """Stream (key, {field: value}) without holding the table in memory."""
        stamp = f"{time.time()}".replace(".", "_")
        conn = psycopg2.connect(**self._conn_kw)
        try:
            cur = conn.cursor(name=f"refs_iter_{self.table}_{stamp}")
            cur.itersize = chunk
            cur.execute(f"SELECT uri, dist, ctype FROM {self.table}")
            for (uri, dist, ctype) in cur:
                yield (uri, self._fields(dist, ctype))
            cur.close()
            conn.commit()
        finally:
            conn.close()

    def iter_keys(self, **kw):
        for (uri, _fields) in self.iter_items():
            yield uri

    def keys(self, **kw):
        return list(self.iter_keys())

    def _getitem(self, db_key, key):
        got = self.get(db_key)
        return None if got is None else got.get(key)

    def _setitem(self, db_key, key, value):
        got = self.get(db_key) or {}
        got[key] = value
        self.set(db_key, got)

    def _items(self, db_key):
        return list((self.get(db_key) or {}).items())

    def _export_state(self):
        return {k: v for (k, v) in self.iter_items()}

    def clear(self):
        with self.conn.cursor() as cur:
            cur.execute(f"TRUNCATE {self.table}")

    # --- backup and restore (lux_pipeline.storage.backup) ---

    def _own_connection(self):
        return psycopg2.connect(**self._conn_kw)

    def backup(self, dest_dir, stem, progress=null_progress):
        conn = self._own_connection()
        try:
            return pg_copy_out(conn, [self.table], dest_dir, stem, progress)
        finally:
            conn.close()

    def restore(self, src_dir, entry, progress=null_progress):
        conn = self._own_connection()
        try:
            return pg_copy_in(conn, [self.table], src_dir, entry, progress)
        finally:
            conn.close()

    def backup_size(self):
        conn = self._own_connection()
        try:
            return pg_size(conn, [self.table])
        finally:
            conn.close()

    def commit(self):
        # autocommit: every write has already landed
        pass

    def queue_length(self, ceiling):
        """How many references are waiting, counted no further than `ceiling`.

        The claim loop only needs the exact number when it is small: it takes
        min(ref_batch, remaining // ref_workers), so once remaining reaches
        ref_batch * ref_workers the answer stops changing. Counting to a
        ceiling is an index-only scan of at most that many rows, where an
        exact count of a queue holding millions would be a full scan on every
        claim -- and reltuples is no use here: it is only as fresh as the
        last ANALYZE, and this queue fills and drains within a phase."""
        with self.conn.cursor() as cur:
            # claimed references are being processed, not waiting
            waiting = f"WHERE {REF_CLAIMED} IS NOT TRUE " if self._marks() else ""
            cur.execute(f"SELECT count(*) FROM (SELECT 1 FROM {self.table} {waiting}"
                        f"LIMIT %s) t", (ceiling,))
            return cur.fetchone()[0]

    def __len__(self):
        """Exact, matching redis DBSIZE. Reporting (lux counts) wants
        the real number; the claim loop uses queue_length() instead."""
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {self.table}")
            return cur.fetchone()[0]

    def __getitem__(self, key):
        return self.get(key)

    def __setitem__(self, key, value):
        return self.set(key, value)

    def __delitem__(self, key):
        return self.delete(key)

    def __contains__(self, key):
        return self.has_item(key)


# What storage.idmap.redis.NetworkOperationMap expires errors after: a week, so
# a transient failure is retried by a later build; successes and redirects
# are kept.
NETWORK_ERROR_TTL = 7 * 24 * 3600

NETWORK_SCHEMA = """
CREATE TABLE IF NOT EXISTS {table} (
    key      TEXT PRIMARY KEY,
    value    TEXT NOT NULL,
    expires  TIMESTAMPTZ
);
"""


class NetworkOperationMap(object):
    """The fetchers' record of what a URL answered, on postgres.

    Same interface as storage.idmap.redis.NetworkOperationMap, so an
    installation without Redis names this in map_networkmap.json: a URL maps
    to the status a fetch got (``"000"`` for no response at all, an HTTP
    error code) or, after a redirect, the identifier it went to. Values come
    back as strings, as Redis gives them. An error carries an expiry, Redis's
    TTL here a column: an expired row reads as absent and is replaced by the
    next write.

    Its own table (``tableName``, else the map's name) in the database the
    caches use; every statement in autocommit on the shared connection, like
    the other maps here."""

    def __init__(self, config):
        self.configs = config["all_configs"]
        self.table = config.get("tableName") or config["name"]
        self._conn_kw = _connect_kwargs(config, self.configs)
        self.conn = _connect(self._conn_kw)
        with self.conn.cursor() as cur:
            cur.execute(NETWORK_SCHEMA.format(table=self.table))

    def shutdown(self):
        # shared connection: left open deliberately, see _connect()
        self.conn = None

    LIVE = "(expires IS NULL OR expires > now())"

    @staticmethod
    def _value_in(value):
        """``(stored string, is an error)``, as the Redis store decides."""
        if value in (0, None):
            value = "000"
        elif isinstance(value, int):
            value = str(value)
        is_error = value in ("0", "000") or (len(value) == 3 and value.isnumeric() and int(value) > 399)
        return value, is_error

    def get(self, key):
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT value FROM {self.table} WHERE key = %s AND {self.LIVE}", (key,))
            row = cur.fetchone()
        return row[0] if row else None

    def set(self, key, value):
        value, is_error = self._value_in(value)
        expires = (datetime.datetime.now(datetime.timezone.utc)
                   + datetime.timedelta(seconds=NETWORK_ERROR_TTL)) if is_error else None
        with self.conn.cursor() as cur:
            cur.execute(f"INSERT INTO {self.table} (key, value, expires) VALUES (%s, %s, %s) "
                        f"ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, "
                        f"expires = EXCLUDED.expires", (key, value, expires))

    def delete(self, key):
        with self.conn.cursor() as cur:
            cur.execute(f"DELETE FROM {self.table} WHERE key = %s", (key,))

    def has_item(self, key):
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT 1 FROM {self.table} WHERE key = %s AND {self.LIVE}", (key,))
            return cur.fetchone() is not None

    def iter_items(self, chunk=1000):
        """Stream the live (key, value) pairs on a connection of its own."""
        stamp = f"{time.time()}".replace(".", "_")
        conn = psycopg2.connect(**self._conn_kw)
        try:
            cur = conn.cursor(name=f"net_iter_{self.table}_{stamp}")
            cur.itersize = chunk
            cur.execute(f"SELECT key, value FROM {self.table} WHERE {self.LIVE}")
            yield from cur
            cur.close()
            conn.commit()
        finally:
            conn.close()

    def iter_keys(self, **kw):
        for (key, _value) in self.iter_items():
            yield key

    def keys(self, **kw):
        return list(self.iter_keys())

    def _export_state(self):
        return dict(self.iter_items())

    def clear(self):
        with self.conn.cursor() as cur:
            cur.execute(f"TRUNCATE {self.table}")

    def commit(self):
        # autocommit: every write has already landed
        pass

    # --- backup and restore (lux_pipeline.storage.backup) ---

    def _own_connection(self):
        return psycopg2.connect(**self._conn_kw)

    def backup(self, dest_dir, stem, progress=null_progress):
        conn = self._own_connection()
        try:
            return pg_copy_out(conn, [self.table], dest_dir, stem, progress)
        finally:
            conn.close()

    def restore(self, src_dir, entry, progress=null_progress):
        conn = self._own_connection()
        try:
            return pg_copy_in(conn, [self.table], src_dir, entry, progress)
        finally:
            conn.close()

    def backup_size(self):
        conn = self._own_connection()
        try:
            return pg_size(conn, [self.table])
        finally:
            conn.close()

    def __len__(self):
        with self.conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {self.table} WHERE {self.LIVE}")
            return cur.fetchone()[0]

    def __getitem__(self, key):
        return self.get(key)

    def __setitem__(self, key, value):
        return self.set(key, value)

    def __delitem__(self, key):
        return self.delete(key)

    def __contains__(self, key):
        return self.has_item(key)
