"""`lux update`'s cascade (docs/incremental-update-spec.md, "Step 5"):
`cascade` against the fake SPARQL server of tests/test_refgraph.py, on the
scenarios docs/incremental.md lists, each as a graph shape asserting
exactly what is deleted; insertion before removal; a rerun after a failure
at every point reaching the same result; the never-delete set; and only
the merged recordcache rows of what is deleted removed."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.process.update.cascade import CascadeStep
from lux_pipeline.process.update.work import WorkDir
from lux_pipeline.sources.lux.marklogic.mapper import MlMapper
from lux_pipeline.storage.idmap.memory import IdMap
from lux_pipeline.storage.qlever.base import QleverError
from lux_pipeline.storage.qlever.refgraph import ReferenceGraph

from test_refgraph import INTERNAL, MEMBER, REFS, TRUE, TYPE, server  # noqa: E402,F401

D = "https://lux.collections.yale.edu/data/"
YCBA = "https://ycba.example/"
EXT = "http://external.example/"
AAT = "http://vocab.getty.edu/aat/"
ML = "lux_pipeline.sources.lux.marklogic.mapper.MlMapper"
GLOBAL_KEY = f"{AAT}300404670##quaType"


def y(name):
    return f"{D}concept/{name}"


class Cfgs:
    """What the cascade reads of the configuration."""
    internal_uri = D

    def __init__(self, tmp_path, url, max_distance=3, ml=ML):
        self.refgraph_url = url
        self.refgraph_dir = str(tmp_path / "refgraph")
        self.data_dir = str(tmp_path)
        self.max_distance = max_distance
        self.internal = {"ycba": {"name": "ycba", "namespace": YCBA}}
        self.results = {"merged": {}, "marklogic": {"mapperClass": ml} if ml else {}}
        self.globals = {}

    def global_keys(self):
        return {"primaryName": GLOBAL_KEY}


class Merged(dict):
    """The merged recordcache: records by UUID."""

    def __init__(self):
        super().__init__()
        self.deleted = []

    def get_multi(self, keys):
        return {k: self[k] for k in keys if k in self}

    def delete(self, key):
        self.deleted.append(key)
        self.pop(key, None)


def data(name, refs, internal):
    return {"id": y(name), "type": "Type",
            "classified_as": [{"id": y(r), "type": "Type"} for r in refs],
            "equivalent": [{"id": f"{YCBA if internal else EXT}{name}", "type": "Type"}]}


def put(server, name, refs, internal):
    server.add(y(name), TYPE, "Type")
    server.add(y(name), MEMBER, f"{YCBA if internal else EXT}{name}")
    for r in refs:
        server.add(y(name), REFS, y(r))
    if internal:
        server.add(y(name), INTERNAL, TRUE)


class Scenario:
    """A graph and merged cache as the last build left them (`before`:
    ``{name: (refs, internal)}``), then an update: `emptied` clusters every
    member of which was deleted, `absorbed` ``{old: new}``, `rebuilt`
    ``{name: (refs, internal)}`` the records merge built (in the merged
    cache, not yet in the graph), `left` deleted members' clusters with
    members left, `globals` names whose YUID a global's key holds."""

    def __init__(self, server, tmp_path, before, emptied=(), absorbed=None, rebuilt=None,
                 left=(), globals=(), max_distance=3):
        self.server = server
        self.tmp_path = tmp_path
        self.before = before
        self.emptied = list(emptied)
        self.absorbed = dict(absorbed or {})
        self.rebuilt = dict(rebuilt or {})
        self.left = list(left)
        self.globals = list(globals)
        self.cfgs = Cfgs(tmp_path, server.url, max_distance)
        self.work = tmp_path / "work"
        self.reset()

    def reset(self):
        """The state before the cascade: graph, map, merged cache, work dir."""
        server = self.server
        server.triples = set()
        for name, (refs, internal) in self.before.items():
            put(server, name, refs, internal)
        server.token = ReferenceGraph(self.cfgs).token()
        self.idmap = IdMap()
        names = set(self.before) | set(self.rebuilt)
        for name in names:
            self.idmap._add(y(name))
            if name in self.emptied or name in self.absorbed:
                continue
            internal = self.rebuilt.get(name, self.before.get(name))[1]
            self.idmap.set(f"{YCBA if internal else EXT}{name}##quaType", y(name))
        for name in self.globals:
            self.idmap.set(GLOBAL_KEY, y(name))
        self.merged = Merged()
        for name, (refs, internal) in self.before.items():
            self.merged[name] = {"data": data(name, refs, internal)}
        for name, (refs, internal) in self.rebuilt.items():
            self.merged[name] = {"data": data(name, refs, internal)}
        if self.work.exists():
            for f in self.work.iterdir():
                f.unlink()
        self.work.mkdir(exist_ok=True)

    def run(self, graph=None):
        graph = graph or ReferenceGraph(self.cfgs)
        identity = {"absorbed": {y(o): y(n) for o, n in self.absorbed.items()},
                    "deleted_members": {}}
        deleted = [{"qua": f"{YCBA}{n}##quaType", "yuid": y(n), "members_left": []}
                   for n in self.emptied]
        deleted += [{"qua": f"{YCBA}{n}-gone##quaType", "yuid": y(n),
                     "members_left": [f"{YCBA}{n}##quaType"]} for n in self.left]
        to_merge = [y(n) for n in self.rebuilt]
        self.cfgs.results["merged"]["recordcache"] = self.merged
        step = CascadeStep(self.cfgs, self.work, idmap=self.idmap, graph=graph)
        step.work.write(WorkDir.IDENTITY, identity)
        step.work.write(WorkDir.DELETED, deleted)
        step.work.write_merge_list((u, None) for u in to_merge)
        return step.run()


def names(result):
    return sorted(u.rsplit("/", 1)[1] for u in result["deleted"])


# --- the scenarios ----------------------------------------------------------------------------

INT, EXT_ = True, False

SCENARIOS = {
    "object deleted, the work only it references goes too": dict(
        before={"obj": (["work"], INT), "work": ([], EXT_)}, emptied=["obj"],
        expect=["obj", "work"]),
    "the work has a second referrer": dict(
        before={"obj": (["work"], INT), "obj2": (["work"], INT), "work": ([], EXT_)},
        emptied=["obj"], expect=["obj"]),
    "a concept and its broader, no other child": dict(
        before={"obj": (["concept"], INT), "concept": (["broader"], EXT_),
                "broader": ([], EXT_)},
        emptied=["obj"], expect=["broader", "concept", "obj"]),
    "a concept and its broader, which has another child": dict(
        before={"obj": (["concept"], INT), "concept": (["broader"], EXT_),
                "broader": ([], EXT_), "obj2": (["concept2"], INT),
                "concept2": (["broader"], EXT_)},
        emptied=["obj"], expect=["concept", "obj"]),
    "one internal member of a cluster with another internal member": dict(
        before={"obj": (["work"], INT), "work": ([], EXT_)}, left=["obj"],
        rebuilt={"obj": (["work"], INT)}, expect=[]),
    "the only internal member of a cluster with external members, unreferenced": dict(
        before={"obj": (["work"], INT), "work": ([], EXT_)}, left=["obj"],
        rebuilt={"obj": (["work"], EXT_)}, expect=["obj", "work"]),
    "the only internal member of a cluster with external members, referenced": dict(
        before={"obj": (["work"], INT), "work": ([], EXT_), "obj2": (["obj"], INT)},
        left=["obj"], rebuilt={"obj": (["work"], EXT_)}, expect=[]),
    "an update drops one agent and adds a new external one": dict(
        before={"obj": (["agentA", "agentC"], INT), "agentA": ([], EXT_),
                "agentC": ([], EXT_)},
        rebuilt={"obj": (["agentB", "agentC"], INT), "agentB": ([], EXT_)},
        expect=["agentA"]),
    "a create referencing existing records": dict(
        before={"work": ([], EXT_), "obj2": (["work"], INT)},
        rebuilt={"new": (["work"], INT)}, expect=[]),
    "two externals referencing each other, reached only through a deleted object": dict(
        before={"obj": (["a"], INT), "a": (["b"], EXT_), "b": (["a"], EXT_)},
        emptied=["obj"], expect=["a", "b", "obj"]),
    "a global referenced only by a deleted record": dict(
        before={"obj": (["g"], INT), "g": ([], EXT_)}, emptied=["obj"], globals=["g"],
        expect=["obj"]),
    "distance 3 by the deleted path, 4 by another": dict(
        before={"obj": (["p1"], INT), "p1": (["p2"], EXT_), "p2": (["t"], EXT_),
                "t": ([], EXT_), "r": (["q1"], INT), "q1": (["q2"], EXT_),
                "q2": (["q3"], EXT_), "q3": (["t"], EXT_)},
        emptied=["obj"], expect=["obj", "p1", "p2", "t"]),
    "an absorbed YUID's referrers rebuilt with the winner": dict(
        before={"r": (["y3"], INT), "y3": (["z"], EXT_), "y4": ([], EXT_),
                "z": ([], EXT_), "r2": (["y4"], INT)},
        absorbed={"y3": "y4"}, rebuilt={"r": (["y4"], INT), "y4": (["z"], EXT_)},
        expect=["y3"]),
}


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_scenario(name, server, tmp_path):
    spec = dict(SCENARIOS[name])
    expect = spec.pop("expect")
    s = Scenario(server, tmp_path, **spec)
    result = s.run()
    assert names(result) == expect
    # the graph describes the new dataset: nothing deleted is in it, every
    # rebuilt record is as merge built it
    subjects = {t[0] for t in server.triples}
    assert not subjects & set(result["deleted"])
    for n, (refs, _internal) in s.rebuilt.items():
        if y(n) not in result["deleted"]:
            assert server.objects(y(n), REFS) == sorted(y(r) for r in refs)
    # the merged rows of what is deleted, and no others
    assert sorted(s.merged.deleted) == expect
    assert sorted(s.merged) == sorted((set(s.before) | set(s.rebuilt)) - set(expect))


def test_a_longer_distance_keeps_the_far_record(server, tmp_path):
    spec = dict(SCENARIOS["distance 3 by the deleted path, 4 by another"])
    spec.pop("expect")
    assert names(Scenario(server, tmp_path, max_distance=4, **spec).run()) == \
        ["obj", "p1", "p2"]


def test_the_absorbed_referrer_points_at_the_winner_in_the_graph(server, tmp_path):
    spec = dict(SCENARIOS["an absorbed YUID's referrers rebuilt with the winner"])
    spec.pop("expect")
    Scenario(server, tmp_path, **spec).run()
    assert server.objects(y("r"), REFS) == [y("y4")]
    assert server.objects(y("y4"), REFS) == [y("z")]


def test_insertion_before_removal(server, tmp_path):
    """T loses its only referrer S, and gains R in the same update: the
    new reference protects it."""
    s = Scenario(server, tmp_path,
                 before={"s": (["t"], INT), "t": ([], EXT_), "r": ([], INT)},
                 rebuilt={"s": ([], INT), "r": (["t"], INT)})
    result = s.run()
    assert result["deleted"] == []
    assert server.subjects(REFS, y("t")) == [y("r")]
    log = [json.loads(line) for line in (s.work / WorkDir.CASCADE_LOG).read_text().splitlines()]
    assert log == [{"yuid": y("t"), "decision": "kept", "reason": "kept: reachable"}]


def test_decisions_are_logged_with_their_reasons(server, tmp_path, caplog):
    s = Scenario(server, tmp_path,
                 before={"obj": (["work", "kept", "g", "int"], INT), "work": ([], EXT_),
                         "kept": ([], EXT_), "other": (["kept"], INT), "g": ([], EXT_),
                         "int": ([], INT)},
                 emptied=["obj"], globals=["g"])
    with caplog.at_level("INFO", logger="lux_pipeline"):
        result = s.run()
    log = {e["yuid"]: e for e in map(json.loads, (s.work / WorkDir.CASCADE_LOG).read_text().splitlines())}
    assert {u: e["reason"] for u, e in log.items()} == {
        y("obj"): "deleted: no members left", y("work"): "deleted: unreachable",
        y("kept"): "kept: reachable", y("g"): "kept: never-delete", y("int"): "kept: reachable"}
    assert log[y("obj")]["targets"] == sorted(y(n) for n in ("work", "kept", "g", "int"))
    assert f"cascade: {y('work')}: deleted: unreachable" in caplog.text
    assert (result["kept"], result["iterations"]) == (3, 4)


# --- the never-delete set ----------------------------------------------------------------------


def test_the_marklogic_mappers_excluded_records_are_never_deleted(server, tmp_path):
    s = Scenario(server, tmp_path, before={"obj": (["heavy"], INT), "heavy": ([], EXT_)},
                 emptied=["obj"])
    key = MlMapper.NON_GLOBAL_EXTERNALS[0]
    s.idmap.set(key, y("heavy"))
    assert names(s.run()) == ["obj"]


def test_the_never_delete_set_is_read_without_building_a_mapper(tmp_path, monkeypatch):
    built = []
    monkeypatch.setattr(MlMapper, "__init__", lambda self, *a: built.append(a))
    cfgs = Cfgs(tmp_path, "http://127.0.0.1:9")
    cfgs.globals = {"x": y("cached")}
    idmap = IdMap()
    idmap._add(y("g"))
    idmap.set(GLOBAL_KEY, y("g"))
    idmap._add(y("heavy"))
    idmap.set(MlMapper.NON_GLOBAL_EXTERNALS[-1], y("heavy"))
    assert CascadeStep(cfgs, tmp_path, idmap=idmap).never_delete() == {y("g"), y("heavy"), y("cached")}
    assert built == []


def test_no_marklogic_record_protects_only_the_globals(tmp_path):
    cfgs = Cfgs(tmp_path, "http://127.0.0.1:9", ml=None)
    idmap = IdMap()
    idmap._add(y("heavy"))
    idmap.set(MlMapper.NON_GLOBAL_EXTERNALS[0], y("heavy"))
    assert CascadeStep(cfgs, tmp_path, idmap=idmap).never_delete() == set()


def test_the_lookups_are_strict(server, tmp_path, monkeypatch):
    seen = []
    plain = IdMap.get_multi

    def get_multi(self, keys, chunk=1000, strict=False):
        if strict:
            seen.append(list(keys))
        return plain(self, keys, chunk=chunk)

    monkeypatch.setattr(IdMap, "get_multi", get_multi)
    s = Scenario(server, tmp_path, before={"obj": ([], INT)}, emptied=["obj"])
    s.run()
    asked = [k for batch in seen for k in batch]
    assert y("obj") in asked and GLOBAL_KEY in asked


# --- reruns --------------------------------------------------------------------------------------


class Flaky(ReferenceGraph):
    """A graph that fails its `fail_at`-th request."""

    def __init__(self, cfgs, fail_at):
        super().__init__(cfgs)
        self.fail_at = fail_at
        self.n = 0

    def _count(self):
        self.n += 1
        if self.n == self.fail_at:
            raise QleverError("the server went away")

    def query(self, sparql, timeout=None):
        self._count()
        return super().query(sparql, timeout)

    def update(self, sparql, timeout=None):
        self._count()
        return super().update(sparql, timeout)


def test_a_rerun_after_a_failure_anywhere_reaches_the_same_result(server, tmp_path):
    spec = dict(before={"obj": (["concept", "a"], INT), "concept": (["broader"], EXT_),
                        "broader": ([], EXT_), "a": (["b"], EXT_), "b": (["a", "c"], EXT_),
                        "c": ([], EXT_), "r": (["y3"], INT), "y3": (["z"], EXT_),
                        "y4": ([], EXT_), "z": ([], EXT_), "other": (["c"], INT)},
                emptied=["obj"], absorbed={"y3": "y4"},
                rebuilt={"r": (["y4"], INT), "y4": ([], EXT_)})
    s = Scenario(server, tmp_path, **spec)
    clean = s.run()
    final = set(server.triples)
    assert names(clean) == ["a", "b", "broader", "concept", "obj", "y3", "z"]
    failures = 0
    for k in range(1, 200):
        s.reset()
        try:
            s.run(Flaky(s.cfgs, k))
            break                       # past the last request: nothing failed
        except QleverError:
            failures += 1
        # the graph is as far as the first attempt got; take it up again
        again = s.run()
        assert again["deleted"] == clean["deleted"], f"failed at request {k}"
        assert set(server.triples) == final, f"failed at request {k}"
        assert sorted(s.merged) == sorted((set(spec["before"]) | set(spec["rebuilt"]))
                                          - set(names(clean)))
    assert failures > 10


def test_the_plan_is_written_before_the_graph_changes(server, tmp_path):
    s = Scenario(server, tmp_path, before={"obj": (["work"], INT), "work": ([], EXT_)},
                 emptied=["obj"])
    with pytest.raises(QleverError):
        # request 1 reads obj's targets; 2 is the first update
        s.run(Flaky(s.cfgs, 2))
    plan = json.loads((s.work / WorkDir.CASCADE_PLAN).read_text())
    assert plan == {"d0": [y("obj")], "candidates": [y("work")]}
    assert (y("obj"), INTERNAL, TRUE) in server.triples        # not yet removed
