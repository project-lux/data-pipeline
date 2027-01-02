"""lux_pipeline.process.backup: the protocol, the portable formats
(storage.portable) and the native copies (storage.postgres.base, LMDB).

Real files throughout for the portable format (memory idmap, filesystem
cache and map, LMDB) and for LMDB's native copy. Postgres is a fake
connection that records every statement, answers the catalog queries and
holds each table's COPY text, so the native COPY path, the drop / truncate
/ load / rebuild order of a restore and its rollback are pinned without a
server. Also: what is refused and why, the manifest, and verify."""

import datetime
import gzip
import json
import os
import random
import sys
from pathlib import Path

import psycopg2
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process import backup as bk
from lux_pipeline.process.backup import Backup
from lux_pipeline.storage.cache.filesystem import FsCache
from lux_pipeline.storage.idmap import postgres as pgidmap
from lux_pipeline.storage.idmap.abstract import AbstractMap
from lux_pipeline.storage.idmap.filesystem import FsMap
from lux_pipeline.storage.idmap.memory import IdMap as MemIdMap
from lux_pipeline.storage.portable import dumps, read_jsonl
from lux_pipeline.storage.postgres.base import LineReader, PostgresStorage, copy_text
from sql_text import sql_text

LUX = "https://lux.collections.yale.edu/data/"


def backup(store, kind, name, directory, **kw):
    """One store in `directory`; its entry."""
    return Backup(directory, {"entries": []}).add(store, kind, name, **kw)


def restore(store, directory, entry, **kw):
    return Backup(directory, {}).restore(store, entry, **kw)


def verify(store, directory, entry, **kw):
    return Backup(directory, {}).verify(entry, store, **kw)


# --- fake postgres -------------------------------------------------------------


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.result = []
        self.rowcount = -1

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        if not isinstance(sql, str):
            self.conn.composed.append(sql)
            sql = sql_text(sql)
        self.conn.begin()
        self.conn.log.append(sql.split()[0] if "pg_" in sql else sql)
        table = params[0] if params else None
        if "FROM pg_attribute" in sql:
            self.result = [(c,) for c in self.conn.columns[table]]
        elif "FROM pg_index" in sql:
            self.result = list(self.conn.indexes.get(table, []))
        elif "FROM pg_constraint" in sql:
            self.result = list(self.conn.constraints.get(table, []))
        elif "pg_table_size" in sql:
            self.result = [(4096 * len(params[0]),)]
        else:
            self.result = []

    def fetchall(self):
        return self.result

    def fetchone(self):
        return self.result[0] if self.result else None

    def copy_expert(self, sql, fh):
        self.conn.begin()
        self.conn.log.append(sql)
        table = sql.split()[1]
        if "TO STDOUT" in sql:
            text = self.conn.tables[table]
            fh.write(text.encode("utf-8"))
            self.rowcount = text.count("\n")
        else:
            data = fh.read()
            if self.conn.fail_on == table:
                raise RuntimeError("COPY failed")
            self.conn.loaded[table] = data.decode("utf-8")
            self.rowcount = data.count(b"\n")


class FakeConn:
    def __init__(self, tables=None, columns=None, constraints=None, indexes=None):
        self.tables = tables or {}
        self.columns = columns or {}
        self.constraints = constraints or {}
        self.indexes = indexes or {}
        self.loaded = {}
        self.log = []
        self.composed = []        # the statements handed to execute as psycopg2.sql compositions
        self.in_transaction = False
        self._autocommit = True
        self.session = None
        self.fail_on = None
        self.closed = False

    def cursor(self, name=None):
        return FakeCursor(self)

    @property
    def autocommit(self):
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value):
        self.outside_a_transaction()
        self._autocommit = value

    def begin(self):
        """A statement was run: it begins a transaction unless in autocommit."""
        self.in_transaction = not self._autocommit

    def outside_a_transaction(self):
        # psycopg2 raises for either inside a transaction, whatever the value
        if self.in_transaction:
            raise psycopg2.ProgrammingError("set_session cannot be used inside a transaction")

    def set_session(self, **kw):
        self.outside_a_transaction()
        self.session = kw

    def commit(self):
        self.in_transaction = False
        self.log.append("COMMIT")

    def rollback(self):
        self.in_transaction = False
        self.log.append("ROLLBACK")

    def close(self):
        # closing ends the transaction; these tests hand the same one out again
        self.in_transaction = False
        self.closed = True


IDMAP_TABLES = {"idmap": "lcnaf:n1##quaPerson\tyuid:aaa\nlcnaf:n2##quaPerson\tyuid:aaa\n",
                "idmap_yuid": "yuid:aaa\t__20261027__\t2026-10-27 10:00:00\nyuid:bbb\t\\N\t\\N\n"}
IDMAP_COLUMNS = {"idmap": ["uri", "yuid"], "idmap_yuid": ["yuid", "token", "minted"],
                 "scratch": ["uri", "yuid"], "scratch_yuid": ["yuid", "token", "minted"]}
IDMAP_CONSTRAINTS = {"idmap": [("idmap_pkey", "PRIMARY KEY (uri)")],
                     "idmap_yuid": [("idmap_yuid_pkey", "PRIMARY KEY (yuid)")]}
IDMAP_INDEXES = {"idmap": [("idmap_yuid_uri_idx",
                            "CREATE INDEX idmap_yuid_uri_idx ON public.idmap USING btree (yuid, uri)")]}


def fake_idmap(conn, table="idmap"):
    """A postgres IdMap without __init__ (no server, no token file)."""
    m = object.__new__(pgidmap.IdMap)
    m.table = table
    m.yuid_table = f"{table}_yuid"
    m.prefix_map_out = {"yuid": LUX, "lcnaf": "http://id.loc.gov/authorities/names/"}
    m.prefix_map_in = {v: k for k, v in m.prefix_map_out.items()}
    m._conn_kw = {}
    m.memory_cache = set()          # anything with clear()
    m.memory_cache.add("stale")
    return m


@pytest.fixture
def pg(monkeypatch):
    conn = FakeConn(dict(IDMAP_TABLES), dict(IDMAP_COLUMNS), dict(IDMAP_CONSTRAINTS),
                    dict(IDMAP_INDEXES))
    monkeypatch.setattr(pgidmap.psycopg2, "connect", lambda **kw: conn)
    return conn


# --- postgres native -------------------------------------------------------------


def test_idmap_backup_copies_both_tables_in_one_snapshot(tmp_path, pg):
    m = fake_idmap(pg)
    entry = backup(m, "map", "idmap", str(tmp_path))
    assert entry["format"] == bk.PG_COPY
    assert entry["store_class"] == "storage.idmap.postgres.IdMap"
    assert entry["files"] == ["idmap.idmap.copy.gz", "idmap.idmap_yuid.copy.gz"]
    assert entry["rows"] == 4
    assert [t["rows"] for t in entry["extra"]["tables"]] == [2, 2]
    assert entry["extra"]["tables"][1]["columns"] == ["yuid", "token", "minted"]
    assert pg.session["readonly"] is True and pg.autocommit is False
    copies = [s for s in pg.log if s.startswith("COPY")]
    assert copies == ["COPY idmap (uri, yuid) TO STDOUT", "COPY idmap_yuid (yuid, token, minted) TO STDOUT"]
    assert pg.log[-1] == "COMMIT"
    with gzip.open(tmp_path / "idmap.idmap_yuid.copy.gz", "rt") as fh:
        assert fh.read() == IDMAP_TABLES["idmap_yuid"]
    assert pg.closed


def test_idmap_restore_drops_truncates_loads_rebuilds_in_one_transaction(tmp_path, pg):
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    pg.log.clear()
    m = fake_idmap(pg)
    assert restore(m, str(tmp_path), entry) == 4
    log = [s for s in pg.log if s != "SELECT"]
    assert log == [
        'DROP INDEX "idmap_yuid_uri_idx"',
        'ALTER TABLE idmap DROP CONSTRAINT "idmap_pkey"',
        'ALTER TABLE idmap_yuid DROP CONSTRAINT "idmap_yuid_pkey"',
        "TRUNCATE idmap, idmap_yuid",
        "COPY idmap (uri, yuid) FROM STDIN",
        "COPY idmap_yuid (yuid, token, minted) FROM STDIN",
        'ALTER TABLE idmap ADD CONSTRAINT "idmap_pkey" PRIMARY KEY (uri)',
        "CREATE INDEX idmap_yuid_uri_idx ON public.idmap USING btree (yuid, uri)",
        'ALTER TABLE idmap_yuid ADD CONSTRAINT "idmap_yuid_pkey" PRIMARY KEY (yuid)',
        "COMMIT",
    ]
    assert pg.loaded == IDMAP_TABLES
    assert not m.memory_cache


def test_a_failed_restore_rolls_back(tmp_path, pg):
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    pg.log.clear()
    pg.fail_on = "idmap_yuid"
    with pytest.raises(RuntimeError, match="COPY failed"):
        restore(fake_idmap(pg), str(tmp_path), entry)
    assert pg.log[-1] == "ROLLBACK" and "COMMIT" not in pg.log


def test_restore_into_a_scratch_table(tmp_path, pg):
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    restore(fake_idmap(pg, table="scratch"), str(tmp_path), entry)
    assert pg.loaded == {"scratch": IDMAP_TABLES["idmap"], "scratch_yuid": IDMAP_TABLES["idmap_yuid"]}


def test_restore_composes_catalogue_names_as_identifiers(tmp_path, pg):
    """A constraint's or an index's name, read from pg_constraint and
    pg_class, is composed as an identifier, never spliced into the text."""
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    pg.constraints["idmap"] = [('odd"pkey', "PRIMARY KEY (uri)")]
    pg.indexes["idmap"] = [('odd"idx', "CREATE INDEX x ON public.idmap USING btree (yuid, uri)")]
    pg.log.clear()
    restore(fake_idmap(pg), str(tmp_path), entry)
    log = [s for s in pg.log if s != "SELECT"]
    assert 'DROP INDEX "odd""idx"' in log
    assert 'ALTER TABLE idmap DROP CONSTRAINT "odd""pkey"' in log
    assert 'ALTER TABLE idmap ADD CONSTRAINT "odd""pkey" PRIMARY KEY (uri)' in log
    # every drop and re-add: idmap's index and constraint, idmap_yuid's constraint
    assert len(pg.composed) == 5


def test_restore_refuses_a_table_missing_a_backed_up_column(tmp_path, pg):
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    pg.columns["idmap"] = ["uri"]
    with pytest.raises(ValueError, match="has columns"):
        restore(fake_idmap(pg), str(tmp_path), entry)
    assert not pg.loaded


def test_restore_into_a_table_that_gained_a_column(tmp_path, pg):
    """A backup from before the registry's missing_since column loads into
    a map that has it: COPY names the backup's columns and the new one
    takes its default."""
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    pg.columns["idmap_yuid"] = ["yuid", "token", "minted", "missing_since"]
    restore(fake_idmap(pg), str(tmp_path), entry)
    assert "COPY idmap_yuid (yuid, token, minted) FROM STDIN" in pg.log
    assert pg.loaded == IDMAP_TABLES


# A manifest as `lux backup` and the idmap's upload have written it since
# 2026-10-28. The backups kept in S3 for disaster recovery say this: the
# format, the class path and the file names must go on being read as they are.
KEPT = {"version": 1, "created": "2026-12-18T14:02:11", "host": "h", "git": "26aec6e0",
        "label": "idmap-20261218T190211Z", "entries": [
            {"name": "idmap", "kind": "map", "store_class": "storage.idmap.postgres.IdMap",
             "format": "pg-copy", "files": ["idmap.idmap.copy.gz", "idmap.idmap_yuid.copy.gz"],
             "rows": 4, "bytes": 180, "seconds": 0.1, "extra": {"tables": [
                 {"table": "idmap", "file": "idmap.idmap.copy.gz", "columns": ["uri", "yuid"],
                  "rows": 2},
                 {"table": "idmap_yuid", "file": "idmap.idmap_yuid.copy.gz",
                  "columns": ["yuid", "token", "minted"], "rows": 2}]}}]}


def test_a_backup_kept_from_before_still_restores(tmp_path, pg):
    for spec in KEPT["entries"][0]["extra"]["tables"]:
        with gzip.open(tmp_path / spec["file"], "wt") as fh:
            fh.write(IDMAP_TABLES[spec["table"]])
    (tmp_path / "manifest.json").write_text(json.dumps(KEPT))
    entry = Backup.open(str(tmp_path)).entries[0]
    assert verify(None, str(tmp_path), entry) == []
    assert restore(fake_idmap(pg), str(tmp_path), entry) == 4
    assert pg.loaded == IDMAP_TABLES


def test_every_postgres_store_is_a_postgres_storage():
    from lux_pipeline.storage.cache.postgres import PooledCache
    for cls in (PooledCache, pgidmap.IdMap, pgidmap.ReferenceMap, pgidmap.NetworkOperationMap):
        assert issubclass(cls, PostgresStorage)
        assert cls.backup_tables is not PostgresStorage.backup_tables
        assert cls.backup_size is PostgresStorage.backup_size


def test_native_entries_restore_only_into_their_class(tmp_path, pg):
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    with pytest.raises(bk.BackupRefused, match="restore it from a portable backup"):
        restore(MemIdMap(), str(tmp_path), entry)


def test_idmap_portable_backup_keeps_tokens_and_memberless_yuids(tmp_path, monkeypatch):
    m = fake_idmap(None)
    monkeypatch.setattr(m, "iter_members", lambda: iter([
        ("http://id.loc.gov/authorities/names/n1##quaPerson", f"{LUX}aaa", None),
        ("http://id.loc.gov/authorities/names/n2##quaPerson", f"{LUX}aaa", "__20261101__")]))
    monkeypatch.setattr(m, "iter_yuid_registry", lambda: iter([
        (f"{LUX}aaa", "__20261027__", "2026-10-27T10:00:00"), (f"{LUX}bbb", None, None)]))
    entry = backup(m, "map", "idmap", str(tmp_path), portable=True)
    assert entry["format"] == bk.IDMAP_JSONL
    assert entry["extra"] == {"members": 2, "yuids": 2}
    assert verify(None, str(tmp_path), entry) == []

    # ... restored into the memory idmap
    mem = MemIdMap()
    assert restore(mem, str(tmp_path), entry) == 2
    assert mem["http://id.loc.gov/authorities/names/n1##quaPerson"] == f"{LUX}aaa"
    # a member no source has any more stays marked, out of its YUID's members
    assert mem["http://id.loc.gov/authorities/names/n2##quaPerson"] == f"{LUX}aaa"
    assert mem[f"{LUX}aaa"] == {"http://id.loc.gov/authorities/names/n1##quaPerson", "__20261027__"}
    assert [r[2] for r in mem.iter_members()] == [None, "__20261101__"]
    assert f"{LUX}bbb" in mem
    assert list(mem.iter_yuid_registry()) == [(f"{LUX}aaa", "__20261027__", None),
                                              (f"{LUX}bbb", None, None)]


def test_idmap_load_portable_into_postgres_is_one_load_in_short_form(tmp_path, pg):
    members = [("http://id.loc.gov/authorities/names/n1##quaPerson", f"{LUX}aaa"),
               ("http://example.org/a\tb", f"{LUX}aaa", "__20261101__")]
    # a row with missing_since, one from before the column had one
    registry = [(f"{LUX}aaa", "__20261027__", "2026-10-27T10:00:00", "__20261101__"),
                (f"{LUX}bbb", None, None)]
    pg.columns["idmap"] = ["uri", "yuid", "missing_since"]
    pg.columns["idmap_yuid"] = ["yuid", "token", "minted", "missing_since"]
    m = fake_idmap(pg)
    assert m.load_portable(iter(members), iter(registry)) == 2
    assert pg.loaded["idmap_yuid"] == ("yuid:aaa\t__20261027__\t2026-10-27T10:00:00\t__20261101__\n"
                                       "yuid:bbb\t\\N\t\\N\t\\N\n")
    assert pg.loaded["idmap"] == ("lcnaf:n1##quaPerson\tyuid:aaa\t\\N\n"
                                  "http://example.org/a\\tb\tyuid:aaa\t__20261101__\n")
    assert "TRUNCATE idmap_yuid, idmap" in pg.log and pg.log[-1] == "COMMIT"


def test_memory_idmap_portable_round_trip(tmp_path):
    src = MemIdMap()
    y = src.mint("http://test.example.com/1##quaPerson")
    src["http://test.example.com/2##quaPerson"] = y
    src._add(y, "__20261028__")
    entry = backup(src, "map", "idmap", str(tmp_path))
    assert entry["format"] == bk.IDMAP_JSONL and entry["rows"] == 2
    dst = MemIdMap()
    dst.mint("http://test.example.com/old##quaPerson")
    restore(dst, str(tmp_path), entry)
    assert dst.data == src.data


def test_a_postgres_cache_copies_its_own_table(tmp_path, monkeypatch):
    from lux_pipeline.storage.cache import postgres as pgcache
    conn = FakeConn({"aat_data_cache": "300001\t{}\n"},
                    {"aat_data_cache": ["identifier", "data"]},
                    {"aat_data_cache": [("aat_data_cache_pkey", "PRIMARY KEY (identifier)")]})
    monkeypatch.setattr(pgcache.psycopg2, "connect", lambda **kw: conn)
    c = object.__new__(pgcache.DataCache)
    c.name = "aat_data_cache"
    c._conn_kw = {"user": "u", "dbname": "d"}
    entry = backup(c, "cache", "aat", str(tmp_path), cache="datacache")
    assert (entry["format"], entry["rows"], entry["cache"]) == (bk.PG_COPY, 1, "datacache")
    assert entry["store_class"] == "storage.cache.postgres.DataCache"
    assert restore(c, str(tmp_path), entry) == 1
    assert conn.loaded == {"aat_data_cache": "300001\t{}\n"}
    assert c.backup_size() == 4096


def test_a_postgres_reference_map_copies_its_own_table(tmp_path, pg):
    pg.tables["all_refs"] = "http://a\t1\tPerson\n"
    pg.columns["all_refs"] = ["uri", "dist", "ctype"]
    r = object.__new__(pgidmap.ReferenceMap)
    r.table = "all_refs"
    r._conn_kw = {}
    entry = backup(r, "map", "all_refs", str(tmp_path))
    assert entry["format"] == bk.PG_COPY and entry["rows"] == 1
    restore(r, str(tmp_path), entry)
    assert pg.loaded["all_refs"] == "http://a\t1\tPerson\n"


def store_classes():
    """Every concrete store class under lux_pipeline/storage (cache and idmap)."""
    import importlib
    import inspect
    out = []
    for mod in ("cache.postgres", "cache.filesystem", "idmap.postgres",
                "idmap.memory", "idmap.filesystem", "lmdb.base",
                "idmap.subsidiary"):
        m = importlib.import_module(f"lux_pipeline.storage.{mod}")
        for name, cls in inspect.getmembers(m, inspect.isclass):
            if cls.__module__ != m.__name__ or name in (
                    "PoolManager", "ReadOnlyMaster",
                    "LmdbFile", "LmdbWriter"):      # files made again, not backed up
                continue
            if issubclass(cls, Exception):
                continue
            out.append(cls)
    return out


@pytest.mark.parametrize("cls", store_classes(), ids=lambda c: f"{c.__module__.split('.', 2)[2]}.{c.__name__}")
def test_every_store_class_backs_up_or_says_why_not(cls):
    if hasattr(cls, "backup_refused"):
        return          # says why (tested above for the two that do)
    readable = any(hasattr(cls, m) for m in ("backup", "iter_items", "items", "iter_keys"))
    writable = (hasattr(cls, "restore") or hasattr(cls, "load_portable")
                or (hasattr(cls, "clear") and (hasattr(cls, "set") or hasattr(cls, "update"))))
    assert readable and writable


# --- refusals ----------------------------------------------------------------------


def test_the_subsidiary_idmap_is_refused_naming_its_master(tmp_path):
    from lux_pipeline.storage.idmap.subsidiary import IdMap as Sub
    s = object.__new__(Sub)
    s.master_name = "idmap"
    with pytest.raises(bk.BackupRefused, match="back up the master map \\('idmap'\\)"):
        backup(s, "map", "sub", str(tmp_path))
    with pytest.raises(bk.BackupRefused, match="master"):
        Backup(str(tmp_path), {}).check_restorable(s, {"format": bk.PG_COPY, "name": "sub"})


def test_unknown_kind():
    with pytest.raises(ValueError, match="kind is one of"):
        backup(MemIdMap(), "table", "x", "/nowhere")


# --- portable: caches and maps ------------------------------------------------------


def fs_cache(tmp_path, name):
    return FsCache({"name": name, "tabletype": "datacache", "base_dir": str(tmp_path)})


def test_cache_portable_round_trip_on_the_filesystem(tmp_path):
    (tmp_path / "a").mkdir()
    src = fs_cache(tmp_path / "a", "aat")
    for i in range(3):
        src.set({"id": f"aat:{i}", "type": "Type"}, identifier=f"30000{i}/x")
    entry = backup(src, "cache", "aat", str(tmp_path / "bk"), cache="datacache")
    assert (entry["format"], entry["rows"], entry["cache"]) == (bk.JSONL, 3, "datacache")
    first = next(read_jsonl(str(tmp_path / "bk" / entry["files"][0])))
    # the file's time is the record's insert_time and record_time
    t = src.metadata("300000/x", "record_time")["record_time"].isoformat()
    assert first == {"k": "300000/x", "v": {"data": {"id": "aat:0", "type": "Type"},
                                            "identifier": "300000/x",
                                            "insert_time": t, "record_time": t}}

    (tmp_path / "b").mkdir()
    dst = fs_cache(tmp_path / "b", "aat")
    dst.set({"id": "stale"}, identifier="stale")
    seen = []
    assert restore(dst, str(tmp_path / "bk"), entry, progress=lambda **kw: seen.append(kw)) == 3
    assert sorted(dst.iter_keys()) == ["300000/x", "300001/x", "300002/x"]
    assert dst["300002/x"]["data"] == {"id": "aat:2", "type": "Type"}
    # restore puts record_time back
    assert dst.metadata("300000/x", "record_time")["record_time"].isoformat() == t
    assert {"advance": 3} in seen and seen[-1] == {"done": True}
    assert verify(dst, str(tmp_path / "bk"), entry) == []


class RefsSource(AbstractMap):
    """The shape of either ReferenceMap's iter_items: key -> {dist, type}."""

    def iter_items(self):
        yield "http://a", {"dist": 1, "type": "Person"}
        yield "http://b", {"dist": 0, "type": None}


class Recorder:
    def __init__(self):
        self.calls = []
        self.cleared = False

    def clear(self):
        self.cleared = True

    def set(self, k, v):
        self.calls.append((k, v))


def test_a_reference_map_restores_into_another_backend(tmp_path):
    entry = backup(RefsSource(), "map", "all_refs", str(tmp_path), portable=True)
    dst = Recorder()
    assert restore(dst, str(tmp_path), entry) == 2
    assert dst.cleared
    assert dst.calls == [("http://a", {"dist": 1, "type": "Person"}),
                         ("http://b", {"dist": 0, "type": None})]


class MultiSource(AbstractMap):
    """A set-valued map, as the redis MultiMap answered: keys and get(), and
    `AbstractMap.iter_items` over them."""

    data = {"http://x": {"http://z", "http://y"}}

    def iter_keys(self):
        return iter(self.data)

    def get(self, k):
        return self.data[k]


def test_a_set_valued_map_is_written_sorted_and_restored_member_by_member(tmp_path):
    entry = backup(MultiSource(), "map", "record_refs", str(tmp_path))
    assert next(read_jsonl(str(tmp_path / entry["files"][0]))) == \
        {"k": "http://x", "v": ["http://y", "http://z"]}
    dst = Recorder()
    restore(dst, str(tmp_path), entry)
    assert dst.calls == [("http://x", "http://y"), ("http://x", "http://z")]


def test_fs_map_portable_round_trip(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    src = FsMap({"base_dir": str(tmp_path / "a"), "name": "redirects", "all_configs": None})
    src["http://a"] = "http://b"
    entry = backup(src, "map", "redirects", str(tmp_path / "bk"))
    dst = FsMap({"base_dir": str(tmp_path / "b"), "name": "redirects", "all_configs": None})
    dst["old"] = "x"
    restore(dst, str(tmp_path / "bk"), entry)
    assert dst.data == {"http://a": "http://b"}


# --- manifest and verify ----------------------------------------------------------


def test_manifest_round_trip_and_refusals(tmp_path):
    out = tmp_path / "before-clear"
    b = Backup.new(str(out))
    assert not out.exists() and not Backup.is_finished(str(out))
    assert b.manifest["version"] == 1 and b.manifest["label"] == "before-clear"
    b.add(MemIdMap(), "map", "idmap")
    assert not Backup.is_finished(str(out))
    b.finish(machine="prod")
    again = Backup.open(str(out))
    assert again.manifest == json.loads(json.dumps(b.manifest))
    assert again.manifest["machine"] == "prod" and [e["name"] for e in again.entries] == ["idmap"]
    with pytest.raises(ValueError, match="already holds a backup"):
        Backup.new(str(out))
    with pytest.raises(ValueError, match="did not finish"):
        Backup.open(str(tmp_path / "nothing"))
    b.finish(version=99)
    with pytest.raises(ValueError, match="version 99"):
        Backup.open(str(out))


def test_verify_finds_missing_and_short_files_and_changed_values(tmp_path, pg):
    entry = backup(fake_idmap(pg), "map", "idmap", str(tmp_path))
    entry["extra"]["tables"][0]["rows"] = 3
    assert verify(None, str(tmp_path), entry) == ["idmap.idmap.copy.gz: 2 rows, manifest says 3"]
    os.remove(tmp_path / "idmap.idmap_yuid.copy.gz")
    assert verify(None, str(tmp_path), entry) == ["idmap.idmap_yuid.copy.gz is missing"]

    src = FsMap({"base_dir": str(tmp_path), "name": "m", "all_configs": None})
    src["a"] = "1"
    src["b"] = "2"
    entry = backup(src, "map", "m", str(tmp_path / "bk"))
    assert verify(src, str(tmp_path / "bk"), entry) == []
    src["b"] = "3"
    assert verify(src, str(tmp_path / "bk"), entry, rng=random.Random(1)) == \
        ["b: the store no longer matches the backup"]


def test_values_are_written_as_json(tmp_path):
    t = datetime.datetime(2026, 10, 28, 9, 30)
    assert dumps({"t": t, "s": {"b", "a"}}) == '{"t":"2026-10-28T09:30:00","s":["a","b"]}'
    assert copy_text(None) == "\\N"
    assert copy_text("a\\b\tc\nd") == "a\\\\b\\tc\\nd"


def test_line_reader_reads_across_lines():
    r = LineReader(iter(["ab\n", "cde\n", "f\n"]))
    assert r.read(3) == b"ab\n"
    assert r.readline() == b"cde\n"
    assert r.read() == b"f\n"
    assert r.read(5) == b""
