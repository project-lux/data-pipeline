"""`lux update`'s identify step (docs/incremental-update-spec.md, "Step 3"):
`IdentityResolver.apply_incremental` through `IdentifyStep.apply`, every
invariant against the memory `IdMap` and against the Postgres-shaped fake
of tests/test_identity_streaming.py. The idmap is written through
`assign_bulk` and `delete` only: a proxy that refuses every other method
holds the map in every test."""

import functools
import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.process.identity_resolver import AssertionLog, IdentityResolver
from lux_pipeline.process.update.identify import IdentifyStep
from lux_pipeline.process.update.work import WorkDir
from lux_pipeline.storage.idmap.memory import IdMap as MemoryIdMap

from test_identity_streaming import FakeIdMap  # noqa: E402

YUID = "https://lux.collections.yale.edu/data/person/"
TEST = "http://test.example.com/"
YCBA = "https://lux.britishart.yale.edu/data/"


class Configs:
    """What the resolver reads: the URI forms, the record types and the
    temp directory. Its external sources give the Postgres-shaped fake the
    prefixes the memory map has built in."""
    internal_uri = "https://lux.collections.yale.edu/data/"
    ok_record_types = {"Person": "person", "Type": "concept"}
    parent_record_types = {}
    external = {"test": {"name": "test", "namespace": TEST},
                "ycba": {"name": "ycba", "namespace": YCBA}}
    results = {"merged": {}}

    def __init__(self, tmp_path):
        self.temp_dir = str(tmp_path / "temp")
        Path(self.temp_dir).mkdir(parents=True, exist_ok=True)

    def is_qua(self, uri):
        return "##qua" in uri

    def split_qua(self, uri):
        return uri.split("##qua")

    def make_qua(self, uri, typ):
        return uri if "##qua" in uri else f"{uri}##qua{typ}"


class PgShaped(FakeIdMap):
    """The streaming tests' Postgres-shaped fake, with the reads and the
    delete an update uses: `get_cluster` (one round trip for a key's YUID
    and its members), `get_multi` of a YUID (its members, as Postgres
    answers), `delete` of a member (its registry row stays)."""

    def get_cluster(self, key, typ=""):
        y = self.members.get(self._manage_key_in(key))
        if y is None:
            return (None, None)
        return (self._manage_value_out(y),
                {self._manage_key_out(k) for k, v in self.members.items() if v == y})

    # set by a test: get_multi raises on this call (1 = the first), as
    # the Postgres map does asked strictly when its query fails
    fail_on_call = None

    def get_multi(self, keys, chunk=1000, strict=False):
        self.multi_calls = getattr(self, "multi_calls", 0) + 1
        if self.fail_on_call is not None and self.multi_calls >= self.fail_on_call:
            if strict:
                raise RuntimeError("connection lost")
            return {k: None for k in keys}
        out = {}
        for key in keys:
            if key.startswith(self.configs.internal_uri):
                iy = self._manage_value_in(key)
                ms = {self._manage_key_out(k) for k, v in self.members.items() if v == iy}
                out[key] = ms or None
            else:
                out.update(super().get_multi([key]))
        return out

    def assign_bulk(self, items):
        """As `postgres.IdMap.assign_bulk`: a member whose prior is the YUID
        is counted unchanged and not written; a YUID no member held is
        registered (minted here)."""
        stats = {"set": 0, "moved": 0, "clusters": 0, "unchanged": 0}
        for yuid, members, prior in items:
            iyuid = self._manage_value_in(yuid)
            stats["clusters"] += 1
            held = False
            for m in members:
                stats["set"] += 1
                old = (prior or {}).get(m)
                if old == yuid:
                    held = True
                    stats["unchanged"] += 1
                    continue
                if old:
                    stats["moved"] += 1
                self.members[self._manage_key_in(m)] = iyuid
            if not held:
                self.yuids.setdefault(iyuid, self.update_token)
        return stats

    def delete(self, key, typ=""):
        self.members.pop(self._manage_key_in(key), None)

    # --- for the tests
    def registry(self):
        return {self._manage_value_out(y) for y in self.yuids}

    def add(self, yuid, members):
        for m in members:
            self.seed(m, yuid)


class Memory(MemoryIdMap):
    def registry(self):
        return {self._manage_key_out(k) for k, v in self.data.items() if isinstance(v, set)}

    def forward(self):
        return {uri: yuid for uri, yuid, _missing in self.iter_members()}

    def add(self, yuid, members):
        self._add(yuid)
        for m in members:
            self.set(m, yuid)


# what an update may call on the map; anything else is a test failure
ALLOWED = {"get", "get_multi", "get_cluster", "assign_bulk", "delete", "prefix_map_in",
           "prefix_map_out", "update_token"}
# named by the spec as never called
FORBIDDEN = ("delete_yuid", "delete_empty_yuids", "expire_yuids", "record_presence",
             "record_member_presence", "set", "mint", "_add", "_remove", "clear")


class Strict:
    """The map as an update sees it: only the reads, `assign_bulk` and
    `delete`; every call recorded."""

    def __init__(self, inner):
        object.__setattr__(self, "inner", inner)
        object.__setattr__(self, "calls", [])

    def __getattr__(self, name):
        if name not in ALLOWED:
            raise AssertionError(f"the update touched idmap.{name}")
        value = getattr(self.inner, name)
        if callable(value):
            @functools.wraps(value)
            def call(*a, **kw):
                self.calls.append(name)
                return value(*a, **kw)
            return call
        return value

    def __setattr__(self, name, value):
        raise AssertionError(f"the update set idmap.{name}")


@pytest.fixture(params=["memory", "postgres-shaped"])
def env(request, tmp_path, monkeypatch):
    cfgs = Configs(tmp_path)
    inner = Memory() if request.param == "memory" else PgShaped(cfgs)
    work = tmp_path / "update" / "work"
    work.mkdir(parents=True)
    diffs = set()
    monkeypatch.setattr(IdentityResolver, "load_diff_pairs", lambda self, nodes: set(diffs))

    class Env:
        def __init__(self):
            self.cfgs, self.map, self.work, self.diffs = cfgs, inner, work, diffs
            self.strict = Strict(inner)

        def qua(self, uri):
            return f"{uri}##quaPerson"

        def short(self, uri):
            return IdentityResolver(cfgs, inner).shorten(self.qua(uri))

        def write(self, *records, n=0):
            """The reconcile step's assertion log: each record its URI and
            its equivalents' (AssertionLog.write_record)."""
            log = AssertionLog(cfgs, inner, n, work_dir=str(work))
            for uri, *equivs in records:
                log.write_record({"data": {"id": uri, "type": "Person",
                                           "equivalent": [{"id": e} for e in equivs]}})
            log.close()

        def apply(self, deleted=()):
            before = inner.registry()
            step = IdentifyStep(cfgs, str(work), idmap=self.strict)
            step.work.write(WorkDir.DELETED, list(deleted))
            out = step.apply()
            # the registry never loses a YUID
            assert before <= inner.registry()
            return out

        def holds(self, uri):
            return inner.forward().get(self.qua(uri))

    return Env()


def y(n):
    return f"{YUID}{n:08d}-0000-0000-0000-000000000000"


A, B, C, D, N = (f"{TEST}{x}" for x in "abcdn")


def test_a_changed_record_with_no_new_equivalence_leaves_the_map_as_it_was(env):
    """It only re-asserts its cluster: touched, not changed, so not
    merged again."""
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    before = env.map.forward()
    env.write((A, B))
    out = env.apply()
    assert env.map.forward() == before
    assert out["stats"]["unchanged"] == out["stats"]["set"] == 2
    assert out["stats"]["moved"] == 0
    assert out["changed_clusters"] == {}
    assert out["touched"] == 1
    assert out["clusters"] == {y(1): sorted([env.qua(A), env.qua(B)])}
    assert out["absorbed"] == {} and out["new_yuids"] == []


def test_a_record_with_no_equivalents_brings_its_whole_cluster(env):
    env.map.add(y(1), [env.qua(A), env.qua(B), env.qua(C)])
    env.write((A,))
    out = env.apply()
    assert out["clusters"] == {y(1): sorted(env.qua(u) for u in (A, B, C))}
    assert out["changed_clusters"] == {}
    assert out["stats"]["unchanged"] == 3 and out["new_yuids"] == []


def test_only_the_cluster_an_external_joins_is_changed(env):
    """The references pass re-asserts every external a changed record
    reaches: those clusters are touched; the one an external joins is
    the only one changed."""
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    env.map.add(y(2), [env.qua(C)])
    env.map.add(y(3), [env.qua(D)])
    env.write((A, B), (C,), (D, N))       # N, a new external, joins D's cluster
    out = env.apply()
    assert env.holds(N) == y(3)
    assert out["changed_clusters"] == {y(3): sorted([env.qua(D), env.qua(N)])}
    assert out["touched"] == 3


def test_a_failed_lookup_raises_before_anything_is_written(env):
    """A Postgres query failing mid-expansion must not read as "no YUID"
    (which would mint for a live cluster and split it): asked strictly,
    the map raises and nothing is written."""
    if not isinstance(env.map, PgShaped):
        pytest.skip("the memory map cannot fail a lookup")
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    env.map.add(y(2), [env.qua(C)])
    before = env.map.forward()
    env.write((A, C))
    env.map.fail_on_call = 2
    with pytest.raises(RuntimeError, match="connection lost"):
        env.apply()
    assert "assign_bulk" not in env.strict.calls
    assert env.map.forward() == before
    assert not (env.work / WorkDir.IDENTITY).exists()


def test_a_failed_lookup_of_a_deleted_record_raises(env):
    if not isinstance(env.map, PgShaped):
        pytest.skip("the memory map cannot fail a lookup")
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    env.map.fail_on_call = 1
    with pytest.raises(RuntimeError):
        env.apply([{"qua": env.qua(B), "yuid": y(1), "members_left": []}])
    assert "delete" not in env.strict.calls
    assert env.holds(B) == y(1)


def test_a_new_record_that_matches_nothing_mints_exactly_one_yuid(env):
    env.map.add(y(1), [env.qua(A)])
    before = env.map.registry()
    env.write((N,))
    out = env.apply()
    resolver = IdentityResolver(env.cfgs, env.map)
    assert out["new_yuids"] == [resolver.mint_yuid(env.qua(N))]
    assert env.map.registry() - before == set(out["new_yuids"])
    assert env.holds(N) == out["new_yuids"][0]
    assert env.holds(A) == y(1)


def test_a_new_record_matching_a_cluster_joins_it(env):
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    env.write((N, A))
    out = env.apply()
    assert env.holds(N) == y(1)
    assert env.holds(A) == y(1) and env.holds(B) == y(1)
    assert out["new_yuids"] == [] and out["absorbed"] == {}
    assert out["changed_clusters"] == {y(1): sorted(env.qua(u) for u in (A, B, N))}


def test_a_new_equivalence_between_two_clusters_absorbs_the_smaller_whole(env):
    env.map.add(y(1), [env.qua(A), env.qua(B), env.qua(N)])
    env.map.add(y(2), [env.qua(C), env.qua(D)])
    env.write((A, C))           # D is in no assertion: it goes with its cluster
    n_yuids = len(env.map.registry())
    out = env.apply()
    for u in (A, B, N, C, D):
        assert env.holds(u) == y(1)
    assert out["absorbed"] == {y(2): y(1)}
    assert y(2) in env.map.registry()           # kept, with no members
    assert len(env.map.registry()) == n_yuids
    assert out["changed_clusters"] == {y(1): sorted(env.qua(u) for u in (A, B, N, C, D))}
    assert out["new_yuids"] == []
    assert out["stats"]["moved"] == 2


def test_the_expansion_follows_a_chain_through_live_clusters(env):
    """A=B, B in Y2 with C, C in this run's assertions with D in Y3."""
    env.map.add(y(2), [env.qua(B), env.qua(C)])
    env.map.add(y(3), [env.qua(D)])
    env.write((N, B), (C, D), n=0)
    out = env.apply()
    assert {env.holds(u) for u in (N, B, C, D)} == {y(2)}
    assert out["absorbed"] == {y(3): y(2)}


def test_a_different_from_pair_keeps_two_clusters_apart(env, caplog):
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    env.map.add(y(2), [env.qua(C)])
    env.diffs.add(tuple(sorted([env.short(B), env.short(C)])))
    env.write((A, C))
    with caplog.at_level(logging.WARNING, logger="lux_pipeline.diffs"):
        out = env.apply()
    assert env.holds(A) == y(1) and env.holds(B) == y(1) and env.holds(C) == y(2)
    assert out["refused"] == 1 and out["absorbed"] == {}
    [rec] = [r for r in caplog.records if r.name == "lux_pipeline.diffs"]
    ev = rec.lux_event
    assert ev["failure"] == "refused_link" and ev["via"] == "update"
    assert sorted(ev["pair"]) == sorted([env.short(A), env.short(C)])


def test_a_different_from_pair_inside_a_live_cluster_never_splits_it(env):
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    env.diffs.add(tuple(sorted([env.short(A), env.short(B)])))
    env.write((A,))
    out = env.apply()
    assert env.holds(A) == y(1) and env.holds(B) == y(1)
    assert out["refused"] == 0


def test_a_deleted_member_leaves_its_cluster(env):
    env.map.add(y(1), [env.qua(A), env.qua(B), env.qua(C)])
    env.map.add(y(2), [env.qua(D)])
    n_yuids = len(env.map.registry())
    out = env.apply([{"qua": env.qua(B), "yuid": y(1), "members_left": []},
                     {"qua": env.qua(D), "yuid": y(2), "members_left": []}])
    assert env.holds(B) is None and env.holds(D) is None
    assert env.holds(A) == y(1) and env.holds(C) == y(1)
    # an emptied cluster keeps its registry row
    assert {y(1), y(2)} <= env.map.registry()
    assert len(env.map.registry()) == n_yuids
    assert out["deleted_members"] == {env.qua(B): y(1), env.qua(D): y(2)}
    # the cluster B left changed (merged again without it); the emptied
    # one has nothing left to merge
    assert out["changed_clusters"] == {y(1): sorted([env.qua(A), env.qua(C)])}
    assert env.strict.calls.count("delete") == 2


def test_a_deleted_member_named_by_an_assertion_is_not_put_back(env):
    env.map.add(y(1), [env.qua(A), env.qua(B)])
    env.write((A, B))            # an external record's equivalent, say
    env.apply([{"qua": env.qua(B), "yuid": y(1), "members_left": [env.qua(A)]}])
    assert env.holds(B) is None and env.holds(A) == y(1)


def test_running_it_twice_changes_nothing_the_second_time(env):
    env.map.add(y(1), [env.qua(A), env.qua(B), env.qua(N)])
    env.map.add(y(2), [env.qua(C)])
    env.map.add(y(3), [env.qua(D)])
    env.write((A, C), (N,))
    deleted = [{"qua": env.qua(D), "yuid": y(3), "members_left": []}]
    first = env.apply(deleted)
    after = env.map.forward()
    registry = env.map.registry()
    second = env.apply(deleted)
    assert env.map.forward() == after and env.map.registry() == registry
    assert second["stats"]["moved"] == 0
    assert second["stats"]["unchanged"] == second["stats"]["set"]
    assert second["changed_clusters"] == first["changed_clusters"]
    # what the map no longer shows is kept from the first attempt's file
    saved = json.loads((env.work / WorkDir.IDENTITY).read_text())
    assert saved["absorbed"] == {y(2): y(1)}
    assert saved["deleted_members"] == {env.qua(D): y(3)}


def test_an_attempt_failing_in_its_writes_leaves_its_changes_listed(env, monkeypatch):
    """identity.json is written before the map is: a rerun finds the
    clusters the failed attempt changed unchanged, and keeps them."""
    env.map.add(y(1), [env.qua(A)])
    env.map.add(y(2), [env.qua(C)])
    env.write((A, C), (N,))
    inner_assign = env.map.assign_bulk

    def fail_after_first(items):
        # one batch written (as one of several would be), then the failure
        inner_assign(items[:1])
        raise RuntimeError("connection lost")

    monkeypatch.setattr(env.map, "assign_bulk", fail_after_first)
    with pytest.raises(RuntimeError):
        env.apply()
    saved = json.loads((env.work / WorkDir.IDENTITY).read_text())
    assert saved["state"] == "applying"
    planned = saved["changed_clusters"]
    assert set(planned) == {y(1), env.holds(N) or IdentityResolver(env.cfgs, env.map)
                            .mint_yuid(env.qua(N))}
    monkeypatch.setattr(env.map, "assign_bulk", inner_assign)
    out = env.apply()
    assert out["state"] == "applied"
    assert out["changed_clusters"] == planned
    assert out["absorbed"] == {y(2): y(1)}


def test_only_assign_bulk_and_delete_write(env):
    env.map.add(y(1), [env.qua(A)])
    env.map.add(y(2), [env.qua(C)])
    env.write((A, C), (N,))
    env.apply([{"qua": env.qua(A), "yuid": y(1), "members_left": []}])
    writes = [c for c in env.strict.calls if c not in ("get", "get_multi", "get_cluster")]
    assert set(writes) <= {"assign_bulk", "delete"}
    for name in FORBIDDEN:
        with pytest.raises(AssertionError):
            getattr(env.strict, name)


def test_a_minted_yuid_another_cluster_holds_is_not_reused(env):
    """N was the least member of the cluster its uuid5 was minted for, and
    left it: a new record N alone must not be put into that cluster."""
    taken = IdentityResolver(env.cfgs, env.map).mint_yuid(env.qua(N))
    env.map.add(taken, [env.qua(A)])
    env.write((N,))
    out = env.apply()
    assert env.holds(A) == taken
    assert env.holds(N) != taken and env.holds(N) == out["new_yuids"][0]


def test_nothing_to_apply_writes_nothing(env):
    env.map.add(y(1), [env.qua(A)])
    out = env.apply()
    assert out["changed_clusters"] == {} and env.strict.calls.count("assign_bulk") == 0
    assert env.holds(A) == y(1)


# --- the metatypes the update's reconcile wrote -------------------------------------------


class MetatypesConfigs:
    """What a ReferenceManager reads to merge metatypes."""
    internal_uri = "https://lux.collections.yale.edu/data/"
    internal = {}
    debug_reconciliation = False

    def __init__(self, tmp_path):
        self.data_dir = str(tmp_path / "data")
        self.temp_dir = str(tmp_path / "temp")
        Path(self.data_dir).mkdir(parents=True, exist_ok=True)

    def instantiate_map(self, name):
        return {"store": {}}


def metatypes_manager(tmp_path, work_dir=None):
    from lux_pipeline.process.reference_manager import ReferenceManager
    return ReferenceManager(MetatypesConfigs(tmp_path), None, work_dir=work_dir)


def test_an_updates_metatypes_are_folded_into_the_builds(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    live = tmp_path / "data" / "metatypes.json"
    mgr = metatypes_manager(tmp_path, str(work))
    live.write_text(json.dumps({"A": ["a1", "a2"], "B": ["b1"]}))
    (work / "metatypes-0.json").write_text(json.dumps({"B": ["b1", "b2"], "C": ["c1"]}))
    (work / "metatypes-1.json").write_text(json.dumps({"C": ["c2", "c1"]}))
    out = mgr.merge_metatypes(into_existing=True)
    assert out == {"A": ["a1", "a2"], "B": ["b1", "b2"], "C": ["c1", "c2"]}
    assert json.loads(live.read_text()) == out
    # the slices stay, so a rerun folds them to the same file
    assert sorted(p.name for p in work.iterdir()) == ["metatypes-0.json", "metatypes-1.json"]
    assert mgr.merge_metatypes(into_existing=True) == out
    assert json.loads(live.read_text()) == out
    assert not list((tmp_path / "data").glob("*.tmp"))


def test_with_no_file_yet_the_update_writes_the_slices_union(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    (work / "metatypes-0.json").write_text(json.dumps({"B": ["b1"]}))
    (work / "metatypes-1.json").write_text(json.dumps({"B": ["b2"], "C": ["c1"]}))
    out = metatypes_manager(tmp_path, str(work)).merge_metatypes(into_existing=True)
    assert out == {"B": ["b1", "b2"], "C": ["c1"]}
    assert json.loads((tmp_path / "data" / "metatypes.json").read_text()) == out


def test_a_builds_merge_still_replaces_the_file_from_the_slices(tmp_path):
    mgr = metatypes_manager(tmp_path)
    live = tmp_path / "data" / "metatypes.json"
    live.write_text(json.dumps({"A": ["a1"]}))
    temp = Path(mgr.configs.temp_dir)
    temp.mkdir(parents=True, exist_ok=True)
    (temp / "metatypes-0.json").write_text(json.dumps({"B": ["b1"]}))
    assert mgr.merge_metatypes() == {"B": ["b1"]}
    assert json.loads(live.read_text()) == {"B": ["b1"]}
    assert list(temp.iterdir()) == []


def test_the_identify_step_folds_the_metatypes(tmp_path, monkeypatch):
    from lux_pipeline.cli import update
    from lux_pipeline.process.update import identify
    calls = []

    class Mgr:
        def __init__(self, cfgs, idmap, work_dir=None):
            calls.append(("init", work_dir))

        def merge_metatypes(self, into_existing=False):
            calls.append(("merge", into_existing))

    monkeypatch.setattr(identify, "ReferenceManager", Mgr)
    monkeypatch.setattr(identify.IdentifyStep, "apply", lambda self: (
        calls.append(("apply",)) or {"changed_clusters": {}, "new_yuids": [], "absorbed": {},
                                     "deleted_members": {}, "refused": 0}))

    class Cfgs:
        def get_idmap(self):
            return None

    hdlr = update.CommandHandler(Cfgs())
    hdlr.run_own_step("identify", str(tmp_path))
    assert calls == [("apply",), ("init", str(tmp_path)), ("merge", True)]
