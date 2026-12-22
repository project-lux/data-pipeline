"""A read-only LMDB snapshot of the identity map, for the steps that only
read it: write-refs, merge and portal.

Merge asks the map about every record (its YUID, its cluster, the YUIDs of
everything it references), and on a map that does not fit in Postgres's
buffers each answer is a random read: on databox_dev the prefetches were
56% of merge's worker time, at 3,200 IOPS. Nothing writes the map after
identify, so those steps can read a copy instead. Measured there on the
51.8M-row map: building the copy took 7 minutes, reading it into the page
cache 2, and a lookup in it 5-7 us against Postgres's 1.6-2.3 ms.

The file is ``<indexes_dir>/idmap/<map name>.lmdb`` (`snapshot_path`), a
build intermediate, not an artifact: identify makes it as its last step
(`phases/identify.make_snapshot`), the merge driver makes it when it is
missing or stale (`MergeManager.prepare_snapshot`), and every step that
reads it falls back to the live map, with a warning, when it cannot use it
(`reader`). It holds three databases:

* ``fwd``: key -> YUID, every row of the member table, a member marked
  missing too (its record is gone, but `get(uri)` still answers its YUID
  so a returning record claims it);
* ``members``: YUID -> its current members (each length-prefixed), every
  YUID with one -- a singleton too, since `idmap[yuid]` must still answer;
  a marked member is left out, as the live map's `get_cluster` leaves it
  out (`postgres.PRESENCE_COLUMN`);
* ``meta``: ``{"meta": JSON}``: `FORMAT`, the map and table it was made
  from, the update token, counts, when, and the `Codec` tables.

Keys and YUIDs are stored in a compact form (`Codec`): the internal short
form the map already uses (``aat:300404670##quaType``), with the namespace
and the ``##qua`` class as one byte each and a UUID as its 16 bytes, so an
internal record's 95-byte URI is 19 bytes and a YUID 17.

It is only as good as its agreement with the map, so: it is used only when
its token is the map's (`problem`), and every write to the Postgres map's
members discards it first (`IdMap._members_changing`), so a map changed by
``lux identify``, ``lux pg-maintain --expire-yuids``, ``lux restore`` or
``lux clear`` has no snapshot until one is made again. A change made with
SQL outside the pipeline is not seen. Only the plain Postgres map has one:
a subsidiary map's answers depend on its master, which can change under it.
"""

import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import time
import uuid

import lmdb

logger = logging.getLogger("lux_pipeline")

FORMAT = 1

# Rows per write transaction while building: bounds the dirty pages one
# transaction holds without making the commits a cost.
COMMIT_EVERY = 1_000_000

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z")
_QUA = "##qua"
# a class or namespace the codec has no byte for: stored as text
_RAW = 0xFF


def snapshot_path(cfgs, map_name=None):
    """Where the snapshot of map `map_name` (default the configured idmap)
    lives: ``<indexes_dir>/idmap/<map name>.lmdb``."""
    return os.path.join(cfgs.indexes_dir, "idmap", f"{map_name or cfgs.idmap_name}.lmdb")


def supported(idmap):
    """Whether `idmap` can have a snapshot: the plain Postgres map only."""
    from lux_pipeline.storage.idmap.postgres import IdMap
    return type(idmap) is IdMap


def discard(path):
    """Remove the snapshot at `path` (and a half-built one beside it).
    Returns whether there was one."""
    had = False
    for p in (path, f"{path}.tmp", f"{path}-lock", f"{path}.tmp-lock"):
        try:
            os.remove(p)
            had = had or p == path
        except FileNotFoundError:
            pass
    return had


# --------------------------------------------------------------------- codec

def _varint(n):
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


class Codec:
    """Compact bytes for the map's internal short-form keys and YUIDs,
    exactly reversible.

    A key is ``[class][namespace][kind][rest]``: `class` the ``##qua``
    class's byte (0: no ``##qua``; 255: one not in the table, left in
    `rest`), `namespace` the byte of the curie prefix (``aat:``) or
    internal namespace it starts with (0: none), `kind` 1 and 16 bytes when
    what follows the namespace is a lower-case UUID, else 0 and the text.
    A YUID ``yuid:<slug>/<uuid>`` is the slug's byte and the 16 bytes; any
    other YUID is 0 and its text.

    The tables are made from the configuration (`for_idmap`) and stored in
    the snapshot, which is read with its own (`from_meta`), so a
    configuration changed since cannot misread it."""

    def __init__(self, prefixes, types, slugs, yuid_prefix="yuid:"):
        for name, table in (("namespaces", prefixes), ("classes", types), ("slugs", slugs)):
            if len(table) > 254:
                raise ValueError(f"{len(table)} {name}: the codec has a byte for 254")
        self.prefixes = list(prefixes)
        self.types = list(types)
        self.slugs = list(slugs)
        self.yuid_prefix = yuid_prefix
        self._prefix_code = {p: i + 1 for i, p in enumerate(self.prefixes)}
        # curie prefixes are found by splitting at the colon; the internal
        # namespaces (full URLs) by trying each, longest first
        self._curies = {p[:-1]: i + 1 for i, p in enumerate(self.prefixes)
                        if p.endswith(":") and "/" not in p}
        self._urls = sorted(((p, i + 1) for i, p in enumerate(self.prefixes)
                             if not (p.endswith(":") and "/" not in p)),
                            key=lambda x: -len(x[0]))
        self._type_code = {t: i + 1 for i, t in enumerate(self.types)}
        self._slug_code = {s: i + 1 for i, s in enumerate(self.slugs)}

    @classmethod
    def for_idmap(cls, idmap):
        """The tables for `idmap` (a Postgres map): its curie prefixes, the
        internal sources' namespaces, the record classes and their slugs."""
        cfgs = idmap.configs
        prefixes = sorted(f"{p}:" for p in idmap.prefix_map_out if p != "yuid")
        prefixes += sorted({c["namespace"] for c in cfgs.internal.values() if c.get("namespace")})
        types = sorted(cfgs.ok_record_types)
        slugs = sorted({s for s in cfgs.ok_record_types.values() if s})
        return cls(prefixes, types, slugs)

    def tables(self):
        return {"prefixes": self.prefixes, "types": self.types, "slugs": self.slugs,
                "yuid_prefix": self.yuid_prefix}

    @classmethod
    def from_meta(cls, tables):
        return cls(tables["prefixes"], tables["types"], tables["slugs"],
                   tables.get("yuid_prefix", "yuid:"))

    # keys

    def key(self, s):
        base, sep, typ = s.partition(_QUA)
        if not sep:
            tcode = 0
        else:
            tcode = self._type_code.get(typ)
            if tcode is None:
                tcode, base = _RAW, s
        pcode = 0
        head, colon, tail = base.partition(":")
        if colon and head in self._curies:
            pcode, rest = self._curies[head], tail
        else:
            rest = base
            if base.startswith("http"):
                for p, code in self._urls:
                    if base.startswith(p):
                        pcode, rest = code, base[len(p):]
                        break
        if len(rest) == 36 and _UUID.match(rest):
            return bytes((tcode, pcode, 1)) + uuid.UUID(rest).bytes
        return bytes((tcode, pcode, 0)) + rest.encode("utf-8")

    def unkey(self, b):
        tcode, pcode, kind = b[0], b[1], b[2]
        rest = str(uuid.UUID(bytes=bytes(b[3:19]))) if kind == 1 else bytes(b[3:]).decode("utf-8")
        s = (self.prefixes[pcode - 1] if pcode else "") + rest
        if tcode and tcode != _RAW:
            s = f"{s}{_QUA}{self.types[tcode - 1]}"
        return s

    # YUIDs

    def yuid(self, s):
        if s.startswith(self.yuid_prefix):
            slug, slash, rest = s[len(self.yuid_prefix):].partition("/")
            code = self._slug_code.get(slug)
            if slash and code and len(rest) == 36 and _UUID.match(rest):
                return bytes((code,)) + uuid.UUID(rest).bytes
        return b"\x00" + s.encode("utf-8")

    def is_yuid(self, s):
        """Whether `s` is ``yuid:<slug>/<uuid>`` with one of LUX's slugs."""
        return self.yuid(s)[0] != 0

    def unyuid(self, b):
        if b[0]:
            return f"{self.yuid_prefix}{self.slugs[b[0] - 1]}/{uuid.UUID(bytes=bytes(b[1:17]))}"
        return bytes(b[1:]).decode("utf-8")

    # member lists

    @staticmethod
    def pack(encoded_keys):
        return b"".join(_varint(len(k)) + k for k in encoded_keys)

    @staticmethod
    def unpack(b):
        out, i, n = [], 0, len(b)
        while i < n:
            ln, shift = 0, 0
            while True:
                c = b[i]
                i += 1
                ln |= (c & 0x7F) << shift
                if c < 0x80:
                    break
                shift += 7
            out.append(bytes(b[i:i + ln]))
            i += ln
        return out


# --------------------------------------------------------------------- build

def _sort(inp, out, tmpdir):
    """Whole-line ``LC_ALL=C sort``, as identify sorts (`LUX_SORT_BUFFER`,
    `LUX_SORT_PARALLEL`): hex sorts in the order of the bytes it spells,
    which is LMDB's key order, so the sorted file can be appended."""
    env = dict(os.environ)
    env["LC_ALL"] = "C"
    parallel = os.getenv("LUX_SORT_PARALLEL") or str(min(os.cpu_count() or 1, 16))
    subprocess.run(["sort", "-t", "\t", "-T", tmpdir, "-S", os.getenv("LUX_SORT_BUFFER", "25%"),
                    f"--parallel={parallel}", "-o", out, inp], env=env, check=True)


def _lines(path):
    with open(path, "rb", buffering=16 * 1024 * 1024) as fh:
        for line in fh:
            a, _, b = line.rstrip(b"\n").partition(b"\t")
            yield bytes.fromhex(a.decode("ascii")), bytes.fromhex(b.decode("ascii"))


def _append(env, db, rows):
    """Append `rows` (already in key order) in transactions of
    `COMMIT_EVERY`. Returns how many."""
    n, batch = 0, []

    def flush():
        with env.begin(write=True, db=db) as txn:
            _, added = txn.cursor().putmulti(batch, append=True)
        if added != len(batch):
            raise RuntimeError(f"idmap snapshot: {len(batch) - added} rows out of key order")

    for row in rows:
        batch.append(row)
        if len(batch) >= COMMIT_EVERY:
            flush()
            n += len(batch)
            batch = []
    if batch:
        flush()
        n += len(batch)
    return n


def _clusters(rows):
    """``(yuid, packed members)`` from ``(yuid, key)`` rows in YUID order."""
    cur, members = None, []
    for y, k in rows:
        if y != cur:
            if cur is not None:
                yield cur, Codec.pack(members)
            cur, members = y, []
        members.append(k)
    if cur is not None:
        yield cur, Codec.pack(members)


def build(cfgs, idmap, path=None, work_dir=None):
    """Make the snapshot of `idmap` at `path` (default `snapshot_path`)
    from one dump of its member table, replacing any there. Returns its
    meta, or None for a map that cannot have one (`supported`).

    The dump is encoded, written as hex (so ``sort`` puts it in the bytes'
    order), sorted by key and by YUID, and appended to a new file, renamed
    over the old one when complete: a reader never sees a half-made one.
    The work files go under `work_dir` (default ``temp_dir``) and are
    removed."""
    if not supported(idmap):
        logger.info(f"idmap snapshot: not made for a {type(idmap).__name__} map")
        return None
    path = path or snapshot_path(cfgs)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    codec = Codec.for_idmap(idmap)
    started = time.time()
    td = tempfile.mkdtemp(prefix="idmap-snapshot-", dir=work_dir or cfgs.temp_dir)
    tmp = f"{path}.tmp"
    discard(tmp)
    try:
        dump = os.path.join(td, "map.tsv")
        with open(dump, "w", buffering=16 * 1024 * 1024) as fh:
            # uri, yuid, missing_since (blank when current): every key
            # answers its YUID, only the current ones are members
            idmap.dump_members(fh, presence=True)
        t_dump = time.time()

        fwd_hex, rev_hex = os.path.join(td, "fwd.hex"), os.path.join(td, "rev.hex")
        too_long, missing, max_key = 0, 0, 511
        with open(dump, encoding="utf-8", buffering=16 * 1024 * 1024) as fh, \
                open(fwd_hex, "w", buffering=16 * 1024 * 1024) as ff, \
                open(rev_hex, "w", buffering=16 * 1024 * 1024) as fr:
            for line in fh:
                k, y, marked = (line.rstrip("\n").split("\t") + [""])[:3]
                ek, ey = codec.key(k).hex(), codec.yuid(y).hex()
                if len(ek) > 2 * max_key:
                    # LMDB's limit: looked up in the live map instead
                    too_long += 1
                else:
                    ff.write(f"{ek}\t{ey}\n")
                if marked:
                    missing += 1
                else:
                    fr.write(f"{ey}\t{ek}\n")
        os.remove(dump)
        t_encode = time.time()

        fwd_sorted, rev_sorted = os.path.join(td, "fwd.sorted"), os.path.join(td, "rev.sorted")
        _sort(fwd_hex, fwd_sorted, td)
        os.remove(fwd_hex)
        _sort(rev_hex, rev_sorted, td)
        os.remove(rev_hex)
        t_sort = time.time()

        size = max(4 * (os.path.getsize(fwd_sorted) + os.path.getsize(rev_sorted)), 1 << 30)
        env = lmdb.open(tmp, map_size=size, max_dbs=3, subdir=False, lock=False,
                        metasync=False, sync=False, readahead=False)
        try:
            rows = _append(env, env.open_db(b"fwd"), _lines(fwd_sorted))
            yuids = _append(env, env.open_db(b"members"), _clusters(_lines(rev_sorted)))
            meta = {
                "format": FORMAT,
                "map": cfgs.idmap_name,
                "table": idmap.table,
                "token": idmap.update_token,
                "rows": rows,
                "yuids": yuids,
                "too_long": too_long,
                "missing": missing,
                "made_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
                "seconds": {"dump": round(t_dump - started, 1),
                            "encode": round(t_encode - t_dump, 1),
                            "sort": round(t_sort - t_encode, 1),
                            "write": round(time.time() - t_sort, 1)},
                "codec": codec.tables(),
            }
            with env.begin(write=True, db=env.open_db(b"meta")) as txn:
                txn.put(b"meta", json.dumps(meta).encode("utf-8"))
            env.sync(True)
        finally:
            env.close()
        os.replace(tmp, path)
        # the next write in this process discards this one in turn
        idmap._snapshot_discarded = False
    except BaseException:
        discard(tmp)
        raise
    finally:
        shutil.rmtree(td, ignore_errors=True)
    meta["seconds"]["total"] = round(time.time() - started, 1)
    meta["bytes"] = os.path.getsize(path)
    logger.info(f"idmap snapshot: {meta['rows']:,} keys, {meta['yuids']:,} YUIDs, "
                f"{meta['bytes'] / 2**30:.1f} GB in {meta['seconds']['total']:.0f}s -> {path}")
    if too_long:
        logger.warning(f"idmap snapshot: {too_long:,} keys too long for LMDB; "
                       f"they are looked up in the live map")
    return meta


# ------------------------------------------------------------------ checking

def read_meta(path):
    """The snapshot's meta, or None when there is no readable one."""
    if not os.path.exists(path):
        return None
    env = lmdb.open(path, readonly=True, lock=False, subdir=False, max_dbs=3)
    try:
        with env.begin(db=env.open_db(b"meta", create=False)) as txn:
            raw = txn.get(b"meta")
        return json.loads(raw) if raw else None
    finally:
        env.close()


def problem(cfgs, idmap, path=None):
    """Why the snapshot at `path` (default `snapshot_path`) cannot answer
    for `idmap`, or None when it can."""
    if not supported(idmap):
        return f"a {type(idmap).__name__} map has no snapshot"
    path = path or snapshot_path(cfgs)
    try:
        meta = read_meta(path)
    except Exception as e:
        return f"{path} is unreadable ({e})"
    if meta is None:
        return f"there is none at {path}"
    if meta.get("format") != FORMAT:
        return f"it is format {meta.get('format')}, not {FORMAT}"
    if (meta.get("map"), meta.get("table")) != (cfgs.idmap_name, idmap.table):
        return (f"it was made from map {meta.get('map')} (table {meta.get('table')}), "
                f"not {cfgs.idmap_name} ({idmap.table})")
    if meta.get("token") != idmap.update_token:
        return f"it was made under token {meta.get('token')}, not {idmap.update_token}"
    return None


# ------------------------------------------------------------------- reading

class ReadOnlyIdMapError(RuntimeError):
    """A write asked of the snapshot."""


class SnapshotIdMap:
    """The map's read calls, answered from the snapshot at `path` with the
    same values as `live` (a Postgres `IdMap`) would give: keys in and
    values out through `live`'s prefix maps. Writes raise
    `ReadOnlyIdMapError`. `live` answers what the snapshot cannot hold (a
    key too long for LMDB) and `has_update_token`.

    One read transaction for the process's life: nothing writes the file
    while it exists (a new one is renamed over it)."""

    memory_cache_enabled = False

    def __init__(self, path, live):
        self.path = path
        self.live = live
        self.configs = live.configs
        self.update_token = live.update_token
        self.env = lmdb.open(path, readonly=True, lock=False, subdir=False, max_dbs=3,
                             readahead=False)
        # every handle before the transaction: one opened after it is not
        # valid in it
        self._fwd = self.env.open_db(b"fwd", create=False)
        self._members = self.env.open_db(b"members", create=False)
        meta_db = self.env.open_db(b"meta", create=False)
        self._txn = self.env.begin(buffers=False)
        self.meta = json.loads(self._txn.get(b"meta", db=meta_db))
        self.codec = Codec.from_meta(self.meta["codec"])
        self._max_key = self.env.max_key_size()
        self._yuid_out = live.prefix_map_out["yuid"]

    # what live does to a key on the way in and a value on the way out

    def _in(self, key):
        return self.live._manage_key_in(key)

    def _out(self, value):
        return self.live._manage_value_out(value)

    def _lookup(self, ikey):
        """`ikey` (internal short form): a YUID's member set, or a key's
        YUID; None when unknown."""
        if ikey.startswith(self.codec.yuid_prefix):
            raw = self._txn.get(self.codec.yuid(ikey), db=self._members)
            if raw is None:
                return None
            return {self._out(self.codec.unkey(m)) for m in Codec.unpack(raw)}
        ek = self.codec.key(ikey)
        if len(ek) > self._max_key:
            return self.live._db_get(ikey)
        raw = self._txn.get(ek, db=self._fwd)
        return self._out(self.codec.unyuid(raw)) if raw is not None else None

    def iter_members(self, prefix):
        """``(yuid, [identifier])`` for every YUID with a current member in
        the external namespace `prefix` (``wikidata``), in YUID order: the
        YUID in internal short form, the identifiers with neither prefix
        nor ``##qua`` class. A scan of the whole file."""
        code = self.codec._curies.get(prefix)
        if code is None:
            raise ValueError(f"the snapshot has no namespace {prefix!r}")
        start = f"{prefix}:"
        for y, raw in self._txn.cursor(db=self._members):
            found = [self.codec.unkey(m).partition(_QUA)[0].removeprefix(start)
                     for m in Codec.unpack(raw) if m[1] == code]
            if found:
                yield self.codec.unyuid(y), found

    def get(self, key, typ=""):
        key = self.live._check_qua(key, typ)
        return self._lookup(self._in(key))

    def __getitem__(self, key):
        return self.get(key)

    def get_cluster(self, key, typ=""):
        """``(yuid, members)``, or ``(None, None)`` for an unknown key, as
        the live map's `get_cluster`."""
        yuid = self.get(key, typ)
        if not yuid:
            return (None, None)
        # a YUID with no current member: the live map's (yuid, set())
        return (yuid, self._lookup(self._in(yuid)) or set())

    def get_multi(self, keys, chunk=1000):
        out = {}
        for key in keys:
            if not self.configs.is_qua(key) and self._yuid_out not in key:
                raise ValueError(f"Need a type: {key}")
            out[key] = self._lookup(self._in(key))
        return out

    def has_item(self, key):
        return self._lookup(self._in(key)) is not None

    __contains__ = has_item

    def count(self, key):
        members = self._lookup(self._in(key))
        return len(members) if members else 0

    def has_update_token(self, key):
        return self.live.has_update_token(key)

    def enable_memory_cache(self):
        pass

    def disable_memory_cache(self):
        pass

    def _refuse(self, *args, **kw):
        raise ReadOnlyIdMapError(f"the idmap snapshot ({self.path}) is read only")

    set = mint = delete = assign_bulk = add_update_token = clear = _refuse
    __setitem__ = __delitem__ = _refuse

    def shutdown(self):
        """Close the snapshot; `live` is the caller's to close."""
        if self.env is not None:
            self._txn.abort()
            self.env.close()
            self.env = None


def reader(cfgs, idmap, what="", quiet=False):
    """A `SnapshotIdMap` over `idmap` when its snapshot can answer for it,
    else `idmap` itself, saying why (a warning; `quiet` makes it info, for
    a step where reading live costs little). `what` names the step for
    the message."""
    why = problem(cfgs, idmap)
    if why is None:
        try:
            return SnapshotIdMap(snapshot_path(cfgs), idmap)
        except Exception as e:
            why = f"it could not be opened ({e})"
    if supported(idmap):
        (logger.info if quiet else logger.warning)(
            f"{what or 'this step'} reads the live idmap: no usable snapshot, {why}")
    return idmap
