"""A YUID's members are its current rows.

Identify keeps the row of a member no cluster took (its record deleted at
the source) and marks it `missing_since` (tests/test_idmap_member_presence.py),
so a returning record claims the identity it had. Until now every reader
still saw the row as a member, so a full build after a deletion wrote the
deleted record's URI back into the merged record's `equivalent` -- while
`lux update` deletes the row outright. The two now agree: a marked member
still answers its YUID (`get(uri)`), but `get(yuid)`, `get_cluster` and
`get_multi` leave it out, on the Postgres map (its statements, no live
server) and on the memory map, which the resolver is run against here.
"""

import random
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.identity_resolver import IdentityResolver
from lux_pipeline.storage.idmap.memory import IdMap as MemoryIdMap
from lux_pipeline.storage.idmap.postgres import PRESENCE_COLUMN, IdMap as PgIdMap
from lux_pipeline.process.utils.uricache import URICache

from test_identity_streaming import StubConfigs, _prefix_maps, qua, write_assertions

INTERNAL = "https://lux.collections.yale.edu/data/"
AAT = "http://vocab.getty.edu/aat/"
Y = f"{INTERNAL}concept/Y"
A, B = qua(AAT + "1"), qua(AAT + "2")


# --- the Postgres statements ---------------------------------------------------------

class Cursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        self.result = self.conn.results.pop(0) if self.conn.results else []

    def fetchall(self):
        return self.result

    def fetchone(self):
        return self.result[0] if self.result else None


class Conn:
    def __init__(self, results=()):
        self.executed = []
        self.results = list(results)

    def cursor(self, name=None):
        return Cursor(self)

    def rollback(self):
        pass


class Configs:
    ok_record_types = {"Type": "concept"}

    def is_qua(self, key):
        return "##qua" in key

    def make_qua(self, key, typ):
        return f"{key}##qua{typ}"


def pg(results=()):
    m = object.__new__(PgIdMap)
    m.configs = Configs()
    m.table, m.yuid_table = "idmap", "idmap_yuid"
    m.prefix_map_out = {"yuid": INTERNAL, "aat": AAT}
    m.prefix_map_in = {v: k for (k, v) in m.prefix_map_out.items()}
    m.memory_cache = URICache(capacity=10)
    m.memory_cache_enabled = False
    m.conn = Conn(results)
    m._hot = Cursor(m.conn)
    m._stmt = {name: name for name in PgIdMap.PREPARED}
    return m


def test_the_member_statements_take_only_current_rows():
    for name in ("rev", "cluster"):
        assert f"{PRESENCE_COLUMN} IS NULL" in PgIdMap.PREPARED[name], name
    # the forward direction is untouched: a marked member still answers its YUID
    for name in ("fwd", "has_uri", "del_uri"):
        assert PRESENCE_COLUMN not in PgIdMap.PREPARED[name], name


def test_get_multi_asks_for_a_yuids_current_members():
    m = pg(results=[[("yuid:concept/Y", "aat:1##quaType")]])
    assert m.get_multi([Y]) == {Y: {A}}
    [(sql, params)] = m.conn.executed
    assert "WHERE yuid = ANY(%s)" in sql and f"AND {PRESENCE_COLUMN} IS NULL" in sql
    assert params == (["yuid:concept/Y"],)


def test_get_multi_of_a_uri_is_unchanged():
    m = pg(results=[[("aat:2##quaType", "yuid:concept/Y")]])
    assert m.get_multi([B]) == {B: Y}
    [(sql, _)] = m.conn.executed
    assert PRESENCE_COLUMN not in sql


def test_get_cluster_leaves_a_marked_member_out():
    """The statement's rows: the YUID with each current member."""
    m = pg(results=[[("yuid:concept/Y", "aat:1##quaType")]])
    assert m.get_cluster(A) == (Y, {A})


def test_get_cluster_of_a_yuid_with_no_current_member_is_the_yuid_and_nothing():
    """The LEFT JOIN's one row with a NULL uri: the key is known, its
    cluster has no record left, which is not the same as an unknown key."""
    m = pg(results=[[("yuid:concept/Y", None)]])
    assert m.get_cluster(B) == (Y, set())
    assert pg(results=[[]]).get_cluster(B) == (None, None)


def test_get_of_a_yuid_with_no_current_member_is_none():
    assert pg(results=[[]]).get(Y) is None
    assert pg(results=[[("aat:1##quaType",)]]).get(Y) == {A}


# --- the memory map ---------------------------------------------------------------

def memory():
    m = MemoryIdMap()
    m.prefix_map_in, m.prefix_map_out = _prefix_maps(StubConfigs())
    m.update_token = "__20261221__"
    m.assign_bulk([(Y, [A, B], None)])
    return m


def test_the_memory_map_keeps_and_reads_member_presence_as_postgres_does():
    m = memory()
    assert m.get_cluster(A) == (Y, {A, B})

    got = m.record_member_presence(missing=[m._manage_key_in(B).decode()])
    assert got == {"missing": 1, "returned": 0}
    assert m.get(B) == Y, "a marked member still answers its YUID"
    assert m.get(Y) == {A}
    assert m.get_cluster(A) == (Y, {A})
    assert m.get_cluster(B) == (Y, {A})
    assert m.get_multi([Y, B]) == {Y: {A}, B: Y}
    assert m.record_member_presence(missing=[m._manage_key_in(B).decode()]) == \
        {"missing": 0, "returned": 0}, "marked once"

    got = m.record_member_presence(returned=[m._manage_key_in(B).decode()])
    assert got == {"missing": 0, "returned": 1}
    assert m.get(Y) == {A, B}


def test_the_memory_dump_carries_the_column_when_asked():
    import io
    m = memory()
    m.record_member_presence(missing=[m._manage_key_in(B).decode()])
    fh = io.StringIO()
    assert m.dump_members(fh) == 2
    assert sorted(fh.getvalue().splitlines()) == ["aat:1##quaType\tyuid:concept/Y",
                                                  "aat:2##quaType\tyuid:concept/Y"]
    fh = io.StringIO()
    m.dump_members(fh, presence=True)
    assert sorted(fh.getvalue().splitlines()) == [
        "aat:1##quaType\tyuid:concept/Y\t", "aat:2##quaType\tyuid:concept/Y\t__20261221__"]


def test_writing_a_marked_member_clears_its_mark():
    """assign_bulk (set) is this build seeing it; delete takes the row and
    the mark with it."""
    m = memory()
    m.record_member_presence(missing=[m._manage_key_in(B).decode()])
    m.set(B, Y)
    assert m.get(Y) == {A, B} and not m.missing
    m.record_member_presence(missing=[m._manage_key_in(B).decode()])
    m.delete(B)
    assert m.get(Y) == {A} and not m.missing and m.get(B) is None


# --- through identify, as a build does it ------------------------------------------

def resolve(cfgs, idmap, work):
    return IdentityResolver(cfgs, idmap).resolve_identity(work_dir=str(work))


def test_a_rebuild_after_a_deletion_leaves_the_deleted_record_out_of_its_cluster(tmp_path):
    """B's record is gone from the source, so the build asserts A alone.
    Identify marks B and keeps its row; merge, reading the cluster, gets A
    alone -- what `lux update` leaves after deleting B's row. B's record
    coming back is asserted again and is a member again."""
    cfgs = StubConfigs(temp_dir=tmp_path)
    m = memory()

    write_assertions(cfgs, [[AAT + "1"]], 1, random.Random(1))
    stats = resolve(cfgs, m, tmp_path)
    assert stats["members_missing"] == 1 and stats["members_returned"] == 0
    assert m.get(B) == Y, "the row stays: B's identity is there to claim"
    assert m.get_cluster(A) == (Y, {A})
    assert m.get(Y) == {A}

    write_assertions(cfgs, [[AAT + "1", AAT + "2"]], 1, random.Random(2))
    stats = resolve(cfgs, m, tmp_path)
    assert stats["members_missing"] == 0 and stats["members_returned"] == 1
    assert m.get_cluster(B) == (Y, {A, B})
