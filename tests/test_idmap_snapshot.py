"""The idmap's read-only snapshot (lux_pipeline/storage/idmap/snapshot.py).

What has to hold: every read gives exactly what the live map gives
(full-form YUIDs, full-form member sets, None for an unknown key); the
compact encoding round-trips every key shape, including the ones it has no
byte for; a snapshot is only used while its token and map are the live
map's; any write to the map discards it; and merge's driver makes one when
it is missing and leaves it alone when it is current.

No Postgres: the map is a Postgres `IdMap` built with object.__new__ and
its dump given as rows.
"""

import logging
import os

import pytest

from lux_pipeline.process.tasks.merge_task import MergeManager
from lux_pipeline.storage.idmap import snapshot
from lux_pipeline.storage.idmap.postgres import IdMap
from lux_pipeline.storage.idmap.snapshot import Codec, ReadOnlyIdMapError, SnapshotIdMap

INTERNAL = "https://lux.collections.yale.edu/data/"
ILS = "https://linked-art.library.yale.edu/node/"
YCBA = "https://ycba.example.org/"
AAT = "http://vocab.getty.edu/aat/"
WD = "http://www.wikidata.org/entity/"
TOKEN = "__20261217__"

U1 = "7fe0be09-f142-4a78-b384-f5363a11e98b"
U2 = "20cdc080-f59a-4d54-aefb-9ace569cea97"
Y1 = "b984dfea-0a61-5d81-8e60-4ef9047c01d3"
Y2 = "034834c1-83e6-5ef9-bc32-14b4b022eb02"
Y3 = "a7edd530-1c94-5cfd-8e11-3040760c192b"
Y4 = "d366b36f-7963-55ab-a061-9b8728b2d1d0"


class Configs:
    ok_record_types = {"Person": "person", "Type": "concept", "Group": "group"}
    internal_uri = INTERNAL
    idmap_name = "idmap"
    internal = {"ils": {"name": "ils", "namespace": ILS},
                "ycba": {"name": "ycba", "namespace": YCBA}}
    external = {"aat": {"name": "aat", "namespace": AAT},
                "wikidata": {"name": "wikidata", "namespace": WD}}

    def __init__(self, tmp):
        self.indexes_dir = str(tmp / "indexes")
        self.temp_dir = str(tmp / "temp")
        os.makedirs(self.temp_dir, exist_ok=True)

    def is_qua(self, key):
        return "##qua" in key

    def make_qua(self, key, typ):
        return f"{key}##qua{typ}"


# (internal short form uri, internal short form yuid[, missing_since]), as
# dump_members(presence=True) writes
ROWS = [
    (f"{ILS}{U1}##quaPerson", f"yuid:person/{Y1}"),
    ("aat:500000001##quaPerson", f"yuid:person/{Y1}"),
    ("wikidata:Q1337342##quaPerson", f"yuid:person/{Y1}"),
    ("aat:300404670##quaType", f"yuid:concept/{Y2}"),
    ("wikidata:Q42##quaType", f"yuid:concept/{Y2}"),
    # a member no cluster took in the last build (its record deleted at
    # the source), marked by identify and kept: it still answers its YUID
    # but is not one of the YUID's members
    ("aat:300000001##quaType", f"yuid:concept/{Y2}", "__20261220__"),
    (f"{ILS}{U2}##quaGroup", f"yuid:group/{Y3}"),            # a singleton
    (f"{YCBA}object/123##quaGroup", f"yuid:group/{Y4}"),     # no UUID in it
    ("wikidata:Q99##quaGroup", f"yuid:group/{Y4}"),
]
MARKED = f"{AAT}300000001##quaType"


def make_map(cfgs, rows=ROWS, token=TOKEN):
    m = object.__new__(IdMap)
    m.configs = cfgs
    m.table = "idmap"
    m.yuid_table = "idmap_yuid"
    m.map_name = "idmap"
    m.update_token = token
    m.prefix_map_out = {"yuid": INTERNAL}
    for cf in cfgs.external.values():
        m.prefix_map_out[cf["name"]] = cf["namespace"]
    m.prefix_map_in = {v: k for (k, v) in m.prefix_map_out.items()}
    m.memory_cache_enabled = False

    def dump(fh, presence=False):
        for u, y, *marked in rows:
            fh.write(f"{u}\t{y}" + (f"\t{marked[0] if marked else ''}" if presence else "") + "\n")
        return len(rows)

    m.dump_members = dump
    return m


def expected(m, rows=ROWS):
    """What the live map answers: full-form key -> full-form YUID (a
    marked member too), and full-form YUID -> its current full-form
    members."""
    fwd, members = {}, {}
    for u, y, *marked in rows:
        fu, fy = m._manage_key_out(u), m._manage_value_out(y)
        fwd[fu] = fy
        if not marked:
            members.setdefault(fy, set()).add(fu)
    return fwd, members


@pytest.fixture
def cfgs(tmp_path):
    return Configs(tmp_path)


@pytest.fixture
def built(cfgs):
    live = make_map(cfgs)
    meta = snapshot.build(cfgs, live)
    reader = SnapshotIdMap(snapshot.snapshot_path(cfgs), live)
    yield live, reader, meta
    reader.shutdown()


# ------------------------------------------------------------------- codec

@pytest.mark.parametrize("key", [
    f"{ILS}{U1}##quaPerson",
    "aat:300404670##quaType",
    f"{YCBA}object/123##quaGroup",
    f"{ILS}{U1.upper()}##quaPerson",          # not a lower-case UUID: text
    "aat:300404670##quaNotAClass",            # a class with no byte
    "aat:300404670",                          # no ##qua
    "unknown:thing##quaPerson",               # a prefix with no byte
    "https://elsewhere.example/x##quaType",   # a namespace with no byte
    f"{ILS}{U1}/more##quaPerson",
    "wikidata:Q1##qua",                       # an empty class
    "aat:caf\u00e9##quaType",
])
def test_codec_round_trips_every_key_shape(cfgs, key):
    c = Codec.for_idmap(make_map(cfgs))
    assert c.unkey(c.key(key)) == key


@pytest.mark.parametrize("yuid", [f"yuid:person/{Y1}", f"yuid:concept/{Y2}",
                                  f"yuid:nosuchslug/{Y1}", f"yuid:person/{Y1.upper()}",
                                  "yuid:person/not-a-uuid", "something-else"])
def test_codec_round_trips_yuids(cfgs, yuid):
    c = Codec.for_idmap(make_map(cfgs))
    assert c.unyuid(c.yuid(yuid)) == yuid


def test_codec_is_compact_for_the_common_shapes(cfgs):
    c = Codec.for_idmap(make_map(cfgs))
    assert len(c.key(f"{ILS}{U1}##quaPerson")) == 19
    assert len(c.yuid(f"yuid:person/{Y1}")) == 17


def test_member_lists_pack_and_unpack(cfgs):
    keys = [b"a", b"", b"x" * 300, bytes(range(256))]
    assert Codec.unpack(Codec.pack(keys)) == keys


# ------------------------------------------------------------------ reading

def test_every_read_matches_the_live_map(built):
    live, reader, meta = built
    fwd, members = expected(live)
    assert meta["rows"] == len(ROWS) and meta["yuids"] == len(members)
    assert meta["missing"] == 1
    for key, yuid in fwd.items():
        assert reader[key] == yuid
        assert reader.get(key) == yuid
        assert reader.get_cluster(key) == (yuid, members[yuid])
        assert key in reader
    for yuid, ms in members.items():
        assert reader[yuid] == ms
        assert reader.count(yuid) == len(ms)
    got = reader.get_multi(list(fwd) + list(members))
    assert got == {**fwd, **members}


def test_a_marked_member_answers_its_yuid_but_is_not_a_member(built):
    """As the live map after identify kept the deleted record's row:
    `get` of the key finds the identity a returning record claims; the
    cluster merge builds has only the records the sources still have."""
    _, reader, _ = built
    y2 = f"{INTERNAL}concept/{Y2}"
    current = {f"{AAT}300404670##quaType", f"{WD}Q42##quaType"}
    assert reader[MARKED] == y2
    assert MARKED in reader
    assert reader[y2] == current
    assert reader.get_cluster(MARKED) == (y2, current)
    assert reader.get_multi([MARKED, y2]) == {MARKED: y2, y2: current}


def test_singletons_still_answer_their_yuid(built):
    live, reader, _ = built
    yuid = f"{INTERNAL}group/{Y3}"
    assert reader[yuid] == {f"{ILS}{U2}##quaGroup"}


def test_unknown_keys_are_none(built):
    _, reader, _ = built
    assert reader[f"{AAT}1##quaType"] is None
    assert reader.get_cluster(f"{AAT}1##quaType") == (None, None)
    assert reader[f"{INTERNAL}person/{Y2}"] is None
    assert reader.get_multi([f"{AAT}1##quaType"]) == {f"{AAT}1##quaType": None}
    assert f"{AAT}1##quaType" not in reader


def test_type_argument_and_unqualified_keys_as_the_live_map(built):
    _, reader, _ = built
    assert reader.get(f"{AAT}300404670", "Type") == f"{INTERNAL}concept/{Y2}"
    with pytest.raises(ValueError):
        reader.get(f"{AAT}300404670")
    with pytest.raises(ValueError):
        reader.get_multi([f"{AAT}300404670"])


def test_writes_are_refused(built):
    _, reader, _ = built
    for call in (lambda: reader.set("a", "b"), lambda: reader.mint("a", "person"),
                 lambda: reader.delete("a"), lambda: reader.assign_bulk([]),
                 lambda: reader.__setitem__("a", "b")):
        with pytest.raises(ReadOnlyIdMapError):
            call()


def test_a_key_too_long_for_lmdb_is_asked_of_the_live_map(cfgs):
    long_key = f"aat:{'9' * 600}##quaType"
    rows = ROWS + [(long_key, f"yuid:concept/{Y2}")]
    live = make_map(cfgs, rows)
    meta = snapshot.build(cfgs, live)
    assert meta["too_long"] == 1
    asked = []
    live._db_get = lambda ikey: asked.append(ikey) or f"{INTERNAL}concept/{Y2}"
    reader = SnapshotIdMap(snapshot.snapshot_path(cfgs), live)
    try:
        assert reader[live._manage_key_out(long_key)] == f"{INTERNAL}concept/{Y2}"
        assert asked == [long_key]
        # the member list still has it
        assert live._manage_key_out(long_key) in reader[f"{INTERNAL}concept/{Y2}"]
    finally:
        reader.shutdown()


# ------------------------------------------------------------------ validity

def test_problem_says_why_a_snapshot_cannot_be_used(cfgs):
    live = make_map(cfgs)
    assert "there is none" in snapshot.problem(cfgs, live)
    snapshot.build(cfgs, live)
    assert snapshot.problem(cfgs, live) is None
    assert "token" in snapshot.problem(cfgs, make_map(cfgs, token="__20270101__"))
    other = make_map(cfgs)
    other.table = "idmap_sam"
    assert "made from map" in snapshot.problem(cfgs, other)


def test_reader_falls_back_to_the_live_map(cfgs, caplog):
    live = make_map(cfgs)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert snapshot.reader(cfgs, live, "merge") is live
    assert "merge reads the live idmap" in caplog.text
    snapshot.build(cfgs, live)
    got = snapshot.reader(cfgs, live, "merge")
    assert isinstance(got, SnapshotIdMap)
    got.shutdown()


def test_only_the_plain_postgres_map_has_one(cfgs):
    class Other(IdMap):
        pass
    m = make_map(cfgs)
    m.__class__ = Other
    assert snapshot.build(cfgs, m) is None
    assert snapshot.reader(cfgs, m) is m


def test_a_rebuild_replaces_the_file(cfgs):
    live = make_map(cfgs)
    snapshot.build(cfgs, live)
    rows = ROWS + [("aat:1##quaType", f"yuid:concept/{Y2}")]
    snapshot.build(cfgs, make_map(cfgs, rows))
    reader = SnapshotIdMap(snapshot.snapshot_path(cfgs), live)
    try:
        assert reader[f"{AAT}1##quaType"] == f"{INTERNAL}concept/{Y2}"
    finally:
        reader.shutdown()
    assert not os.path.exists(snapshot.snapshot_path(cfgs) + ".tmp")


class Cursor:
    rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, *a):
        pass


class Memory:
    def clear(self):
        pass


def test_a_write_to_the_map_discards_its_snapshot(cfgs):
    live = make_map(cfgs)
    snapshot.build(cfgs, live)
    path = snapshot.snapshot_path(cfgs)
    live._cursor = Cursor
    live.memory_cache = Memory()
    live.clear()
    assert not os.path.exists(path)
    # made again, the next write discards it again
    snapshot.build(cfgs, live)
    assert os.path.exists(path)
    live.clear()
    assert not os.path.exists(path)


def test_counting_what_would_expire_keeps_it(cfgs):
    live = make_map(cfgs)
    snapshot.build(cfgs, live)
    live.missing_summary = lambda: {}
    live._cursor = Cursor
    try:
        live.expire_yuids("__20260101__", dry_run=True)
    except Exception:
        pass   # the stub cannot answer the count; only the discard matters
    try:
        live.expire_yuids("__20260101__", True)
    except Exception:
        pass
    assert os.path.exists(snapshot.snapshot_path(cfgs))


# --------------------------------------------------------------- merge driver

def manager(cfgs, live, **kw):
    m = object.__new__(MergeManager)
    cfgs.get_idmap = lambda: live
    m.configs = cfgs
    m.live_idmap = kw.get("live_idmap", False)
    m.recids = kw.get("recids", [])
    m.my_worker = kw.get("my_worker", -1)
    return m


def test_merge_makes_a_missing_snapshot_then_reuses_it(cfgs):
    live = make_map(cfgs)
    assert manager(cfgs, live).prepare_snapshot() == "made"
    assert snapshot.problem(cfgs, live) is None
    assert manager(cfgs, live).prepare_snapshot() == "current"


def test_merge_remakes_a_stale_snapshot(cfgs):
    snapshot.build(cfgs, make_map(cfgs, token="__20250101__"))
    live = make_map(cfgs)
    assert manager(cfgs, live).prepare_snapshot() == "made"


def test_merge_never_makes_one_for_a_slice_a_record_list_or_live_reads(cfgs):
    live = make_map(cfgs)
    assert manager(cfgs, live, live_idmap=True).prepare_snapshot() == "live"
    assert manager(cfgs, live, recids=["x"]).prepare_snapshot() == "skipped"
    assert manager(cfgs, live, my_worker=3).prepare_snapshot() == "skipped"
    assert not os.path.exists(snapshot.snapshot_path(cfgs))


def test_merge_reads_live_when_it_cannot_make_one(cfgs, caplog):
    live = make_map(cfgs)

    def broken(fh):
        raise OSError("disk full")
    live.dump_members = broken
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        assert manager(cfgs, live).prepare_snapshot() == "failed"
    assert "workers read the live map" in caplog.text
    assert not os.path.exists(snapshot.snapshot_path(cfgs) + ".tmp")


def test_the_final_mapper_reads_the_map_it_is_given():
    from lux_pipeline.sources.lux.final.mapper import Cleaner
    from lux_pipeline.process.reidentifier import Reidentifier
    m = object.__new__(Cleaner)
    m.idmap = "live"
    m.reidentifier = object.__new__(Reidentifier)
    m.reidentifier.idmap = "live"
    m.reidentifier.batch = {"k": "v"}
    m.use_idmap("snap")
    assert (m.idmap, m.reidentifier.idmap, m.reidentifier.batch) == ("snap", "snap", {})
