"""AbstractMap and AbstractIdmap, the interfaces of the maps, every store
honouring them, and the settings and retries that maps and caches kept in
Postgres share (PostgresStorage)."""

import inspect
import re
from pathlib import Path
from types import SimpleNamespace

import psycopg2
import psycopg2.errors
import pytest

from lux_pipeline.storage.cache.postgres import PooledCache
from lux_pipeline.storage.idmap import filesystem, memory, postgres, subsidiary
from lux_pipeline.storage.idmap.abstract import AbstractIdmap, AbstractMap
from lux_pipeline.storage.postgres.base import PostgresStorage

IDMAPS = [memory.IdMap, filesystem.IdMap, postgres.IdMap, subsidiary.IdMap]
MAPS = [filesystem.FsMap, postgres.ReferenceMap, postgres.NetworkOperationMap, *IDMAPS]
INTERNAL = "https://lux.collections.yale.edu/data/"
AAT = "http://vocab.getty.edu/aat/"


def required(cls):
    """The methods `cls` leaves to the store."""
    return [n for n, f in vars(cls).items()
            if inspect.isfunction(f) and "raise NotImplementedError()" in inspect.getsource(f)]


def lacks(store, cls):
    return [n for n in required(cls) if getattr(store, n) is getattr(cls, n)]


@pytest.mark.parametrize("store", MAPS)
def test_every_map_provides_the_required_methods(store):
    assert set(required(AbstractMap)) == {"get", "set", "delete", "has_item", "iter_keys",
                                          "clear", "__len__"}
    assert issubclass(store, AbstractMap) and lacks(store, AbstractMap) == []


@pytest.mark.parametrize("store", IDMAPS)
def test_every_idmap_provides_the_required_methods(store):
    # the map in a file is not one identify can write
    allowed = ["assign_bulk"] if store is filesystem.IdMap else []
    assert set(required(AbstractIdmap)) == {"mint", "assign_bulk"}
    assert issubclass(store, AbstractIdmap) and lacks(store, AbstractIdmap) == allowed


@pytest.mark.parametrize("name", [
    "has_update_token", "add_update_token", "iter_members", "iter_yuid_registry",
    "load_portable", "backup", "restore", "backup_refused", "change_marker", "dump_members",
    "dump_registry", "record_presence", "record_member_presence", "expire_yuids",
    "ensure_covering_indexes", "index_sizes", "popitems", "queue_length", "release_claims",
    "standing", "iter_divergence"])
def test_what_only_some_maps_can_do_is_not_in_the_interface(name):
    """Callers find these with getattr, or ask isinstance (pg_maintain)."""
    assert not hasattr(AbstractIdmap, name)


@pytest.mark.parametrize("name", ["iter_items", "is_empty", "close", "portable_registry",
                                  "master_name"])
def test_what_every_map_answers_is_in_the_interface(name):
    assert hasattr(AbstractMap, name)


@pytest.mark.parametrize("name", ["has_update_token_multi", "token_date", "optimize",
                                  "disable_memory_cache", "enable_memory_cache"])
def test_what_every_idmap_answers_is_in_the_interface(name):
    assert hasattr(AbstractIdmap, name) and not hasattr(AbstractMap, name)


def test_what_kind_of_map_it_is():
    """The portable registry is the memory and Postgres maps' (the
    subsidiary's through the Postgres one); only the subsidiary has a
    master."""
    assert [c for c in MAPS if c.portable_registry] == [memory.IdMap, postgres.IdMap,
                                                        subsidiary.IdMap]
    assert AbstractMap.master_name is None and all(c.master_name is None for c in MAPS)


@pytest.fixture
def configs(tmp_path):
    (tmp_path / "idmap_update_token.txt").write_text("__20261222__\n")
    return SimpleNamespace(
        data_dir=str(tmp_path), internal_uri=INTERNAL,
        external={"aat": {"name": "aat", "namespace": AAT}}, defaults={},
        ok_record_types={"Type": "concept"}, is_qua=lambda k: "##qua" in k,
        make_qua=lambda k, t: f"{k}##qua{t}")


@pytest.fixture
def fsmap(configs, tmp_path):
    return filesystem.IdMap({"name": "idmap", "base_dir": str(tmp_path), "all_configs": configs})


def test_a_map_is_a_dict(fsmap):
    fsmap["a"] = "1"
    fsmap.update({"b": "2"})
    assert fsmap["a"] == "1" and "b" in fsmap and "c" not in fsmap and fsmap["c"] is None
    assert fsmap.keys() == ["a", "b"] and len(fsmap) == 2
    del fsmap["a"]
    assert fsmap.keys() == ["b"]


def test_the_defaults_look_up_clusters(fsmap):
    """The map in a file has neither get_cluster nor get_multi of its own."""
    yuid = fsmap.mint(AAT + "1", "concept", "Type")
    key = AAT + "1##quaType"
    assert re.fullmatch(re.escape(INTERNAL) + r"concept/[0-9a-f-]{36}", yuid)
    fsmap.add_update_token(yuid)
    assert fsmap.get_cluster(key) == (yuid, {key}) == fsmap.get_cluster(AAT + "1", "Type")
    assert fsmap.get_cluster("nope##quaType") == (None, None)
    assert fsmap.get_multi([key, "x##quaType"]) == {key: yuid, "x##quaType": None}


def test_the_defaults_every_map_has(fsmap):
    """The map in a file has neither iter_items nor is_empty of its own."""
    assert fsmap.is_empty()
    fsmap["a"] = "1"
    fsmap["b"] = "2"
    assert not fsmap.is_empty()
    assert list(fsmap.iter_items()) == [("a", "1"), ("b", "2")]
    assert fsmap.close() is None


def test_strict_is_taken_and_ignored_by_default(fsmap):
    key = AAT + "1##quaType"
    yuid = fsmap.mint(AAT + "1", "concept", "Type")
    assert fsmap.get_multi([key], strict=True) == {key: yuid}


def test_update_tokens_many_at_once_by_default(fsmap):
    """`has_update_token` asked of each; a map that keeps no tokens raises
    AttributeError, as asking it directly does (the subsidiary catches it)."""
    yes = fsmap.mint(AAT + "1", "concept", "Type")
    no = fsmap.mint(AAT + "2", "concept", "Type")
    fsmap.add_update_token(yes)
    assert fsmap.has_update_token_multi([yes, no]) == {yes}
    with pytest.raises(AttributeError):
        memory.IdMap().has_update_token_multi(["x"])


def test_maintenance_does_nothing_by_default():
    m = memory.IdMap()
    assert (m.optimize(), m.disable_memory_cache(), m.enable_memory_cache()) == (None,) * 3


def test_token_date():
    assert AbstractIdmap.token_date("__20261207__") == "2026-12-07"
    assert AbstractIdmap.token_date("__20261207a__") == "2026-12-07"
    assert AbstractIdmap.token_date("__days3__") == "__days3__"
    assert AbstractIdmap.token_date(None) is None


def test_a_write_needs_a_class(fsmap):
    with pytest.raises(ValueError, match="Unknown type: Nope"):
        fsmap.mint(AAT + "1", "concept", "Nope")
    with pytest.raises(ValueError, match="Need a type"):
        fsmap.mint(AAT + "1", "concept")


def test_memory_keeps_prefixed_bytes_and_gives_whole_uris():
    m = memory.IdMap()
    yuid = m.mint("http://test.example.com/1", "concept")
    assert b"test:1" in m.data and m.data[b"test:1"].startswith(b"yuid:concept/")
    assert m.get(yuid) == {"http://test.example.com/1"}
    assert set(m.keys()) == {yuid, "http://test.example.com/1"}
    m.clear()
    assert len(m) == 0


@pytest.mark.parametrize("text", ["20261222", "__2026", ""])
def test_a_bad_update_token_is_refused(configs, tmp_path, text):
    (tmp_path / "idmap_update_token.txt").write_text(text)
    with pytest.raises(ValueError, match="badly formed"):
        AbstractIdmap.read_update_token(configs)


def test_no_copies_of_the_shared_values():
    """Values two stores share are defined once, on the class both have."""
    root = Path(postgres.__file__).parents[1]
    text = {str(p.relative_to(root)): p.read_text() for p in root.rglob("*.py")}
    for name in ("DEADLOCK_RETRIES", "DEADLOCK_BACKOFF", "_fmt_bytes"):
        assert [f for f, s in text.items() if name in s] == []
    for name in ("WRITE_CHUNK", "GROW_ATTEMPTS"):
        assert len([f for f, s in text.items() if re.search(rf"^\s*{name} = ", s, re.M)]) == 1


# --- what PostgresStorage gives caches and maps ----------------------------


@pytest.fixture
def store(monkeypatch):
    s = PostgresStorage()
    s.waits = []
    monkeypatch.setattr("lux_pipeline.storage.postgres.base.time.sleep", s.waits.append)
    return s


def test_the_settings_come_from_the_store_then_the_cache_defaults(store):
    store._read_settings({"name": "all_refs"}, {})
    assert (store.deadlock_retries, store.deadlock_backoff) == (5, 0.05)
    store._read_settings({"deadlock_retries": 8}, {"deadlock_retries": 3, "deadlock_backoff": 1})
    assert (store.deadlock_retries, store.deadlock_backoff) == (8, 1.0)
    assert PostgresStorage.deadlock_retries == 5
    with pytest.raises(ValueError, match="deadlock_retries cannot be 0"):
        store._read_settings({"deadlock_retries": 0})


def test_caches_and_maps_share_the_retries():
    for cls in (PooledCache, postgres.IdMap, postgres.ReferenceMap, postgres.NetworkOperationMap):
        assert cls._retrying is PostgresStorage._retrying


def test_a_deadlock_is_retried_after_longer_waits(store):
    calls, back = [], []

    def run():
        calls.append(1)
        if len(calls) < 3:
            raise psycopg2.errors.DeadlockDetected()
        return "done"

    assert store._retrying(run, "x", rollback=lambda: back.append(1)) == "done"
    assert len(calls) == 3 and len(back) == 2 and len(store.waits) == 2
    assert 0.025 <= store.waits[0] <= 0.075 and 0.05 <= store.waits[1] <= 0.15


def test_the_last_deadlock_and_any_other_error_are_raised(store, caplog):
    store.deadlock_retries = 2

    def dead():
        raise psycopg2.errors.DeadlockDetected()

    with pytest.raises(psycopg2.errors.DeadlockDetected):
        store._retrying(dead, "all_refs: merging 3 references")
    assert "all_refs: merging 3 references: deadlocked 2 times" in caplog.text
    assert len(store.waits) == 1
    with pytest.raises(ZeroDivisionError):
        store._retrying(lambda: 1 / 0, "x")
    assert len(store.waits) == 1
