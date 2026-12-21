"""`lux update` against small synthetic datasets, one a pattern
(docs/incremental.md, "Testing: synthetic patterns and an oracle").

Each file in tests/update_patterns/ (the format: its README.md) is a
dataset, the changes a source's feed delivers, and what must follow. For
each, on a W00 installation (`make_configs`):

1. the pattern's records go into the sources' datacaches and a full build
   runs in this process through ``lux``'s own entry point: ``lux reconcile``
   (its tail: identify, metatypes, write-refs) and ``lux merge``; the
   reference graph, the fake SPARQL server of tests/test_refgraph.py, is
   loaded with the merged records' `refgraph_triples`;
2. each update's harvests are written as file feeds
   (`process/base/file_feed`) and ``lux harvest`` walks them; the change
   log must hold an entry for every activity;
3. ``lux update --to cascade`` runs every step, as
   tests/test_update_end_to_end.py runs it (`check_ready` stubbed for the
   fake graph);
4. the merged records deleted (``cascade.json``, the merged recordcache and
   the graph) must be all and only the pattern's ``deleted``, the rest of
   the records before the update its ``kept``, the records after the update
   ``kept`` plus ``created``; the identity expectations must hold; and the
   graph must be the merged records' lines exactly;
5. the oracle: a second installation gets the pattern's records with every
   change applied directly (not harvested), the idmap as the first
   installation's build left it (a full build never starts a new map:
   ``lux build --clear`` keeps it), and a full build; its merged YUIDs,
   members, ``internal`` flags and ``refs`` edges must equal the updated
   installation's.

What is not the pipeline's: the reconciler passes records through (the
equivalences are the records' own ``equivalent`` lists), every mapper's
``transform`` passes the record through (a synthetic record is already
Linked Art), the different-from store is empty, the idmap is the memory map
and the reference queues are in memory. Everything else is the real code.
"""

import copy
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry
from lux_pipeline.cli import update
from lux_pipeline.process.base.file_feed import activity, write_feed
from lux_pipeline.process.phases import reconcile as reconcile_phase
from lux_pipeline.process.refgraph_triples import refgraph_triples
from lux_pipeline.progress import read_run
from lux_pipeline.storage.refgraph import ReferenceGraph

from test_refgraph import server  # noqa: E402,F401
from test_update_end_to_end import Queues  # noqa: E402
from test_update_merge import AAT, GLOBALS, Map, qua  # noqa: E402
from webui_fixtures import INTERNAL_URI, make_configs  # noqa: E402

PATTERNS = Path(__file__).parent / "update_patterns"
SOURCES = ("ycba", "yuag", "aat", "ulan", "lcnaf")
HARVESTER = "lux_pipeline.process.base.file_feed.FileHarvester"
CONTEXT = "https://linked.art/ns/v1/linked-art.json"
# one harvest's activities are this time and a second on each; every
# harvest a day later than the one before, all after the seeded records'
# insert times, which the walk stops at
FEED_DAY = "2100-01-{:02d}T00:00:{:02d}"


def pattern_files():
    return sorted(PATTERNS.glob("*.json"))


class Queue(Queues):
    """The reference queues as a whole build uses them too: write-refs
    reads every done reference."""

    def iter_items(self):
        return iter(list(self.items()))


# --- one installation ----------------------------------------------------------------


class Instance:
    """A W00 installation for one pattern: the sources of `SOURCES`, the
    internal ones harvesting from file feeds, a memory idmap (`prior`, an
    earlier installation's map state, copied), the reference queues in
    memory."""

    def __init__(self, root, pattern, monkeypatch, prior=None):
        settings = dict(pattern.get("settings") or {})
        extra = {name: {"harvesterClass": HARVESTER} for name in ("ycba", "yuag")}
        if settings:
            extra["base"] = settings
        cfgs = self.cfgs = make_configs(root, instantiate=True, sources=SOURCES, extra=extra)
        self.root = Path(root)
        self.monkeypatch = monkeypatch

        class PassThrough:
            def __init__(self, *a, **kw):
                pass

            def reconcile(self, rec):
                return rec

        monkeypatch.setattr(reconcile_phase, "Reconciler", PassThrough)
        idmap = self.idmap = Map()
        if prior is not None:
            idmap.data = copy.deepcopy(prior)
        cfgs.get_idmap = lambda: idmap
        # no wait for other workers' references: there are none
        cfgs.reference_idle_timeout = 0
        cfgs.reference_idle_poll = 0
        self.queues = {"all_refs": Queue(), "done_refs": Queue()}
        real = cfgs.instantiate_map
        cfgs.instantiate_map = lambda n: ({"store": self.queues[n]} if n in self.queues
                                          else real(n))

        class NoDiffs:
            def reconcile(self, uri, which="equivs"):
                return []

        cfgs.results["merged"]["reconciler"] = NoDiffs()
        for group in (cfgs.internal, cfgs.external):
            for name, src in group.items():
                src["mapper"].transform = (
                    lambda rec, rectype, reference=False, name=name:
                    {"data": copy.deepcopy(rec["data"]), "source": name})
        globals_cfg = {g: f"30099990{i}" for i, g in enumerate(GLOBALS)}
        globals_cfg.update(pattern.get("globals") or {})
        for g, ident in globals_cfg.items():
            cfgs.globals_cfg[g] = ident
            key = qua(f"{AAT}{ident}", "Type")
            cfgs.globals[g] = idmap[key] if prior is not None else idmap.mint(key, "concept")
        self.merged = cfgs.results["merged"]["recordcache"]
        self.namespaces = [src["namespace"] for src in cfgs.internal.values()]
        self.use()

    def use(self):
        """Make this installation the one ``runtime.get_configs()`` and
        every ``lux`` command run in this process answers with."""
        self.monkeypatch.setattr(runtime, "get_configs", lambda *a, **kw: self.cfgs)

    # --- records ---

    def source(self, name):
        return self.cfgs.internal.get(name) or self.cfgs.external[name]

    def uri(self, handle):
        name, ident = handle.split(":", 1)
        return f"{self.source(name)['namespace']}{ident}"

    def expand(self, handle, body):
        """`body` as a Linked Art record of `handle`: its ``id`` the
        source's URI, every ``"id": "<source>:<identifier>"`` below made the
        URI too."""
        def walk(node):
            if isinstance(node, dict):
                out = {}
                for k, v in node.items():
                    if k == "id" and isinstance(v, str) and ":" in v and \
                            v.split(":", 1)[0] in SOURCES:
                        out[k] = self.uri(v)
                    else:
                        out[k] = walk(v)
                return out
            if isinstance(node, list):
                return [walk(v) for v in node]
            return node
        return {"@context": CONTEXT, "id": self.uri(handle), **walk(body)}

    def seed(self, records):
        """Put `records` (``{handle: body}``) into the datacaches."""
        for handle, body in records.items():
            name, ident = handle.split(":", 1)
            self.source(name)["datacache"][ident] = self.expand(handle, body)

    # --- the pipeline ---

    def lux(self, *argv):
        self.use()
        code = entry.run(list(argv))
        assert code == 0, f"lux {' '.join(argv)} exited {code}"

    def build(self, label="build"):
        """A full build: reconcile every internal source (its tail is
        identify, metatypes and write-refs), then merge."""
        prefix = self.root / "logs" / label
        internal = ",".join(self.cfgs.internal)
        self.lux("reconcile", "--source", internal, "--engine", "null", "--max-workers", "1", "--no-ui",
                 "--prefix", str(prefix / "reconcile"))
        self.lux("merge", "--engine", "null", "--max-workers", "1", "--no-ui", "--live-idmap",
                 "--prefix", str(prefix / "merge"))

    def harvest(self, activities, n):
        """Write `activities` (the pattern's, for harvest `n`) as each
        source's file feed and run ``lux harvest`` over those sources.
        Returns the change log entries it wrote, ``[(source, change,
        identifier)]``."""
        feeds = {}
        for i, act in enumerate(activities):
            name, ident = act["record"].split(":", 1)
            assert name in self.cfgs.internal, f"{act['record']}: only internal sources harvest"
            feed = feeds.setdefault(name, {"activities": [], "records": {}})
            body = act.get("body")
            rectype = body["type"] if body else self.record_type(act["record"])
            feed["activities"].append(activity(act["change"], self.uri(act["record"]),
                                               rectype, FEED_DAY.format(n + 1, i)))
            if body is not None:
                feed["records"][ident] = self.expand(act["record"], body)
        before = {name: self.change_log(name) for name in feeds}
        for name, feed in feeds.items():
            write_feed(str(Path(self.cfgs.data_dir) / "feeds" / name), feed["activities"],
                       feed["records"])
        self.lux("harvest", "--source", ",".join(feeds), "--engine", "null", "--max-workers", "1", "--no-ui",
                 "--prefix", str(self.root / "logs" / f"harvest-{n}"))
        return [(name, e["change"], e["identifier"])
                for name in feeds for e in self.change_log(name)[len(before[name]):]]

    def change_log(self, name):
        path = Path(self.cfgs.data_dir) / "changes" / f"{name}.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]

    def record_type(self, handle):
        name, ident = handle.split(":", 1)
        rec = self.source(name)["datacache"][ident]
        assert rec is not None, f"{handle}: a delete of a record not in the datacache"
        return rec["data"]["type"]

    def update(self, n):
        """``lux update --to cascade``, every step run in this process.
        Returns the cascade's result (``cascade.json``)."""
        self.use()
        self.monkeypatch.setattr(update, "check_ready", lambda cfgs: None)
        hdlr = update.CommandHandler(self.cfgs)
        hdlr.run_step = lambda argv: entry.run(argv[4:])
        prefix = str(self.root / "logs" / f"update-{n}")
        args, rest = entry.build_parser().parse_known_args(
            ["update", "--to", "cascade", "--prefix", prefix, "--engine", "null", "--max-workers", "1", "--no-ui"])
        args.log = "INFO"
        hdlr.process(args, rest)
        rec = read_run(prefix)
        assert rec["exit"] == 0, rec
        work = Path(prefix) / "work"
        casc = work / "cascade.json"
        return json.loads(casc.read_text()) if casc.exists() else {"deleted": []}

    # --- what it holds ---

    def yuid(self, handle):
        """The YUID the idmap gives `handle`'s record now, None when none."""
        return self.idmap[qua(self.uri(handle), self.type_of[handle])]

    def lines(self):
        """``{yuid: [refgraph lines]}`` of every merged record."""
        out = {}
        for rec in self.merged.iter_records():
            lines, skipped = refgraph_triples(rec["data"], self.namespaces, INTERNAL_URI)
            assert not skipped
            out[rec["data"]["id"]] = lines
        return out

    def state(self):
        """The merged records as the oracle compares them: ``{yuid:
        {"type", "members", "internal", "refs"}}``."""
        out = {}
        for y, lines in self.lines().items():
            st = {"type": None, "members": set(), "internal": False, "refs": set()}
            for line in lines:
                s, p, o = parse_line(line)
                if p.endswith("recordType>"):
                    st["type"] = o
                elif p.endswith("member>"):
                    st["members"].add(o)
                elif p.endswith("refs>"):
                    st["refs"].add(o)
                elif p.endswith("internal>"):
                    st["internal"] = True
            out[y] = st
        return out


def parse_line(line):
    s, p, o = line[:-2].split(" ", 2)
    return s.strip("<>"), p, o.strip("<>").strip('"')


def graph_triples(inst):
    """Every line of `inst`'s merged records as the fake server holds a
    triple: ``(s, p, o)``, plain values, the boolean as ``"true"``."""
    out = set()
    for lines in inst.lines().values():
        for line in lines:
            s, p, o = parse_line(line)
            out.add((s, p[1:-1], "true" if p.endswith("internal>") else o))
    return out


def load_graph(server, inst):
    """The reference graph of `inst`'s merged records, as ``lux refgraph
    build`` would load the export: every record's lines."""
    server.triples.clear()
    for t in graph_triples(inst):
        server.add(*t)


def record_types(pattern):
    """``{handle: class}`` of every record the pattern has or creates."""
    out = {h: body["type"] for h, body in pattern["records"].items()}
    for upd in pattern["updates"]:
        for harvest in upd["harvests"]:
            for act in harvest:
                if act.get("body"):
                    out[act["record"]] = act["body"]["type"]
    return out


def apply_changes(records, pattern):
    """The pattern's records with every change of every update applied
    directly, in order: what the second installation is built from."""
    out = dict(records)
    for upd in pattern["updates"]:
        for harvest in upd["harvests"]:
            for act in harvest:
                if act["change"] == "delete":
                    out.pop(act["record"], None)
                else:
                    out[act["record"]] = act["body"]
    return out


# --- the test ------------------------------------------------------------------------------


@pytest.fixture(params=pattern_files(), ids=lambda p: p.stem)
def pattern(request):
    data = json.loads(request.param.read_text())
    data["name"] = request.param.stem
    if data.get("xfail"):
        request.node.add_marker(pytest.mark.xfail(reason=data["xfail"], strict=True))
    return data


def test_update_pattern(pattern, tmp_path, monkeypatch, server):
    records = pattern["records"]
    expect = pattern["expect"]

    # --- 1. the built dataset and its graph -------------------------------------------
    a = Instance(tmp_path / "a", pattern, monkeypatch)
    a.cfgs.refgraph_url = server.url
    a.cfgs.refgraph_dir = str(tmp_path / "refgraph")
    server.token = ReferenceGraph(a.cfgs).token()
    a.seed(records)
    a.type_of = record_types(pattern)
    a.build()
    prior_map = copy.deepcopy(a.idmap.data)
    load_graph(server, a)
    before = a.state()
    named_before = {h: a.yuid(h) for h in records}
    globals_y = {y for y in a.cfgs.globals.values()}

    def handles(yuids, named):
        by_yuid = {}
        for h, y in named.items():
            if y is not None:
                by_yuid.setdefault(y, []).append(h)
        return {y: sorted(by_yuid.get(y, [])) for y in yuids}

    # every record the pattern names as there before the update was built
    for h in expect.get("deleted", []) + expect.get("kept", []):
        assert named_before.get(h) in before, f"{h} has no merged record after the build"

    # --- 2. and 3. the harvests and the updates --------------------------------------------
    deleted_total = set()
    harvest_n = 0
    for n, upd in enumerate(pattern["updates"]):
        for harvest in upd["harvests"]:
            logged = a.harvest(harvest, harvest_n)
            harvest_n += 1
            want = [(act["record"].split(":", 1)[0], act["change"],
                     act["record"].split(":", 1)[1]) for act in harvest]
            got = [(src, "update" if ch == "create" else ch, ident) for src, ch, ident in logged]
            want = [(src, "update" if ch == "create" else ch, ident) for src, ch, ident in want]
            assert sorted(got) == sorted(want), "the change log is not the harvest's activities"
        result = a.update(n)
        deleted = set(result.get("deleted") or ())
        if "deleted" in upd:
            assert handles(deleted, named_before) == handles(
                {named_before[h] for h in upd["deleted"]}, named_before), \
                f"update {n}'s cascade deleted something else"
        deleted_total |= deleted

    # --- 4. all and only ----------------------------------------------------------------------
    after = a.state()
    want_deleted = {named_before[h] for h in expect.get("deleted", [])}
    want_kept = {named_before[h] for h in expect.get("kept", [])}
    assert not want_deleted & want_kept, "the pattern names a record both deleted and kept"
    assert set(before) - globals_y == want_deleted | want_kept, (
        "the pattern's deleted and kept are not every record the build made: "
        f"{handles(set(before) - want_deleted - want_kept, named_before)}")
    assert deleted_total == want_deleted, (
        f"cascade deleted {handles(deleted_total, named_before)}, "
        f"wanted {handles(want_deleted, named_before)}")
    created = {a.yuid(h) for h in expect.get("created", [])}
    assert None not in created, "a created record has no YUID"
    assert set(after) - globals_y == want_kept | created, (
        f"merged records after the update: {sorted(set(after) - globals_y)}, wanted "
        f"kept {sorted(want_kept)} and created {sorted(created)}")
    for h in expect.get("absent", []):
        y = a.yuid(h)
        assert y is None or y not in after, f"{h} has a merged record"
    # the graph is the merged records' lines, no more and no less
    assert server.triples == graph_triples(a)

    for h in expect.get("globals_kept", []):
        y = named_before[h]
        assert y in globals_y and y in before and y in after, f"{h}: the global's record went"
    for src, dest in expect.get("refs", []):
        assert a.yuid(dest) in after[a.yuid(src)]["refs"], f"{src} does not reference {dest}"

    # identity
    for h in expect.get("removed", []):
        assert a.yuid(h) is None, f"{h} is still in the idmap"
    for cluster in expect.get("clusters", []):
        ys = {a.yuid(h) for h in cluster}
        assert len(ys) == 1 and None not in ys, f"{cluster} are not one cluster: {ys}"
        y = ys.pop()
        assert after[y]["members"] == {a.uri(h) for h in cluster}, \
            f"{cluster}: the merged record's members are {after[y]['members']}"

    # --- 5. the oracle ------------------------------------------------------------------------
    b = Instance(tmp_path / "b", pattern, monkeypatch, prior=prior_map)
    b.seed(apply_changes(records, pattern))
    b.build()
    rebuilt = b.state()
    a.use()
    mine = {y: st for y, st in after.items() if y not in globals_y}
    theirs = {y: st for y, st in rebuilt.items() if y not in globals_y}
    differences = oracle_differences(mine, theirs)
    known = pattern.get("oracle_xfail")
    if known:
        # the update's own checks above hold; the rebuild is known to differ
        assert differences, ("the rebuild now agrees with the update: take "
                             f"oracle_xfail out of {pattern['name']}.json")
        pytest.xfail(f"{known} ({'; '.join(differences)})")
    assert not differences, "\n".join(differences)


def oracle_differences(mine, theirs):
    """What differs between the updated installation's merged records and
    the rebuild's, each a line."""
    out = []
    for y in sorted(set(mine) - set(theirs)):
        out.append(f"{y} only after the update: {mine[y]}")
    for y in sorted(set(theirs) - set(mine)):
        out.append(f"{y} only after the rebuild: {theirs[y]}")
    for y in sorted(set(mine) & set(theirs)):
        if mine[y] != theirs[y]:
            diff = {k: (mine[y][k], theirs[y][k]) for k in mine[y] if mine[y][k] != theirs[y][k]}
            out.append(f"{y}: update != rebuild in {diff}")
    return out
