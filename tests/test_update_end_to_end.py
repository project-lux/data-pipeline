"""`lux update` end to end on the W00 installation (with a ``marklogic``
results record, the real MarkLogic mapper): every step
run through `lux`'s own entry point in this process (the update's children
are `_entry.run` calls on their argv, not processes), a memory idmap in
place of the filesystem one, the reference queues in memory, the
reconciler a pass-through, and the reference graph the fake SPARQL server
of tests/test_refgraph.py. A harvest changed one object (it now references
a concept), deleted a member of a two-object cluster and deleted an object
whose work only it referenced: the update rebuilds the clusters, the
cascade deletes the emptied cluster's record and the work's, and the
export writes the patch files and moves the change log to done."""

import gzip
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry
from lux_pipeline.cli import update
from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.process.phases import reconcile as reconcile_phase
from lux_pipeline.progress import read_run
from lux_pipeline.storage.qlever.refgraph import ReferenceGraph

from test_refgraph import INTERNAL, MEMBER, REFS, TRUE, TYPE, server  # noqa: E402,F401
from test_update_export import MARKLOGIC, ML_GLOBALS  # noqa: E402
from test_update_merge import AAT, GLOBALS, Map, concept, obj, qua  # noqa: E402
from test_update_reconcile import Queue  # noqa: E402
from webui_fixtures import make_configs, make_installation  # noqa: E402


class Queues(Queue):
    def release_claims(self):
        return 0


def test_lux_update(tmp_path, monkeypatch, server):
    root = make_installation(tmp_path / "inst")
    (root / "config_cache" / "marklogic.json").write_text(json.dumps(MARKLOGIC))
    cfgs = make_configs(root, instantiate=True)
    idmap = Map()
    monkeypatch.setattr(cfgs, "get_idmap", lambda: idmap)
    monkeypatch.setattr(runtime, "get_configs", lambda *a, **kw: cfgs)
    cfgs.refgraph_url = server.url
    cfgs.refgraph_dir = str(tmp_path / "refgraph")
    server.token = ReferenceGraph(cfgs).token()
    for i, g in enumerate(GLOBALS):
        cfgs.globals_cfg[g] = f"30099990{i}"
        cfgs.globals[g] = idmap.mint(qua(f"{AAT}30099990{i}", "Type"), "concept")
    # and the ones the MarkLogic and QLever mappers read
    for i, g in enumerate(g for g in ML_GLOBALS if g not in GLOBALS):
        cfgs.globals_cfg[g] = f"30099991{i}"
        cfgs.globals[g] = idmap.mint(qua(f"{AAT}30099991{i}", "Type"), "concept")
    queues = {"all_refs": Queues(), "done_refs": Queues()}
    real = cfgs.instantiate_map
    monkeypatch.setattr(cfgs, "instantiate_map",
                        lambda n: {"store": queues[n]} if n in queues else real(n))

    class Reconciler:
        def __init__(self, *a, **kw):
            pass

        def reconcile(self, rec):
            return rec

    monkeypatch.setattr(reconcile_phase, "Reconciler", Reconciler)
    ycba, aat = cfgs.internal["ycba"], cfgs.external["aat"]
    monkeypatch.setattr(aat["mapper"], "transform",
                        lambda rec, rectype, reference=False: {"data": dict(rec["data"]),
                                                               "source": "aat"})
    ns = ycba["namespace"]
    merged = cfgs.results["merged"]["recordcache"]
    k = lambda n: qua(f"{ns}object/{n}", "HumanMadeObject")   # noqa: E731

    # --- the built dataset -------------------------------------------------------
    old1 = obj(ns, 1, "as last built")
    for n, rec in ((1, old1), (2, obj(ns, 2, "two")), (3, obj(ns, 3, "three")),
                   (9, obj(ns, 9, "nine", ["300000099"]))):
        ycba["datacache"][f"object/{n}"] = rec
        ycba["recordcache"][f"object/{n}"] = rec
    aat["datacache"]["300033618"] = concept("300033618", "paintings")
    aat["recordcache"]["300000099##quaType"] = concept("300000099", "a work")
    y1 = idmap.mint(k(1), "object")
    y2 = idmap.mint(k(2), "object")
    idmap.set(k(3), y2)
    y9 = idmap.mint(k(9), "object")
    yw = idmap.mint(qua(f"{AAT}300000099", "Type"), "concept")
    for y, data in ((y1, old1), (y2, obj(ns, 2, "two")), (y9, obj(ns, 9, "nine")),
                    (yw, concept("300000099", "a work"))):
        merged[y.rsplit("/", 1)[1]] = dict(data, id=y)
    # the reference graph of that dataset
    for y, internal in ((y1, True), (y2, True), (y9, True), (yw, False)):
        server.add(y, TYPE, "HumanMadeObject")
        if internal:
            server.add(y, INTERNAL, TRUE)
    server.add(y9, REFS, yw)

    # --- what the harvest did -------------------------------------------------------
    new1 = obj(ns, 1, "as harvested", ["300033618"])
    ycba["datacache"]["object/1"] = new1
    for n in (3, 9):
        del ycba["datacache"][f"object/{n}"]
        del ycba["recordcache"][f"object/{n}"]
    log = ChangeLog(cfgs)
    log.record("ycba", {"change": "update", "identifier": "object/1", "uri": f"{ns}object/1",
                        "type": "HumanMadeObject", "time": "2026-12-21T09:00:00"})
    for n in (3, 9):
        log.record("ycba", {"change": "delete", "identifier": f"object/{n}",
                            "uri": f"{ns}object/{n}", "type": "HumanMadeObject",
                            "time": "2026-12-21T09:05:00"})
    temp_refs = Path(cfgs.temp_dir) / "reference_uris.txt"
    temp_refs.parent.mkdir(parents=True, exist_ok=True)
    temp_refs.write_text("dist|uri\n")

    # --- lux update ----------------------------------------------------------------------
    monkeypatch.setattr(update, "check_ready", lambda cfgs: None)
    hdlr = update.CommandHandler(cfgs)
    ran = []

    def run_step(argv):
        ran.append(argv[4:])
        return entry.run(argv[4:])

    hdlr.run_step = run_step
    prefix = str(tmp_path / "logs" / "update-1")
    args, rest = entry.build_parser().parse_known_args(
        ["update", "--prefix", prefix, "--engine", "null", "--no-ui"])
    args.log = "INFO"
    hdlr.process(args, rest)

    work = Path(prefix) / "work"
    assert [a[0] if a[0] != "update" else a[2] for a in ran] == [
        "changes", "reconcile", "identify", "merge", "cascade", "export"]
    assert ran[3][:4] == ["merge", "--work-dir", str(work), "--live-idmap"]
    rec = read_run(prefix)
    assert rec["exit"] == 0, rec

    # identify: object/1's concept a new cluster; the deleted members gone
    ident = json.loads((work / "identity.json").read_text())
    yc = idmap[qua(f"{AAT}300033618", "Type")]
    assert yc in ident["new_yuids"]
    assert idmap[k(3)] is None and idmap[k(9)] is None
    # and folded the reconcile's metatypes into the live file, keeping its slices
    assert (Path(cfgs.data_dir) / "metatypes.json").exists()
    assert list(work.glob("metatypes-*.json"))

    # merge: object/1's cluster, the one a member left, the new concept's
    built = [line.split("\t")[0] for line in (work / "to_merge.txt").read_text().splitlines()]
    assert sorted(built) == sorted([y1, y2, yc])
    m1 = merged[y1.rsplit("/", 1)[1]]["data"]
    assert m1["_label"] == "as harvested"
    assert [c["id"] for c in m1["classified_as"]] == [yc]
    m2 = merged[y2.rsplit("/", 1)[1]]["data"]
    assert [e["id"] for e in m2["equivalent"]] == [f"{ns}object/2"]
    assert merged[yc.rsplit("/", 1)[1]] is not None

    # cascade: the emptied cluster and the work only it referenced
    result = json.loads((work / "cascade.json").read_text())
    assert result["deleted"] == sorted([y9, yw])
    assert merged[y9.rsplit("/", 1)[1]] is None and merged[yw.rsplit("/", 1)[1]] is None
    assert server.objects(y1, REFS) == [yc]
    assert not any(t[0] in (y9, yw) for t in server.triples)
    assert rec["counts"]["clusters_built"] == 3
    assert rec["counts"]["cascade_deleted"] == 2
    # nothing of the build's in temp_dir was touched
    assert temp_refs.read_text() == "dist|uri\n"

    # export: the three built records for MarkLogic, the two deleted, the
    # patches; the change log done
    label = "1"
    out = Path(cfgs.exports_dir) / "updates"
    assert rec["exports"]["marklogic"] == str(out / f"update_{label}.jsonl.gz")
    with gzip.open(rec["exports"]["marklogic"], "rt") as fh:
        docs = [json.loads(line) for line in fh]
    assert sorted(d["json"]["id"] for d in docs) == sorted([y1, y2, yc])
    assert Path(rec["exports"]["deletes"]).read_text() == "".join(
        f"{y}\n" for y in sorted([y9, yw]))
    with gzip.open(rec["exports"]["discovery"], "rt") as fh:
        discovery = fh.read()
    assert f"<{y9}>" in discovery and "INSERT DATA" in discovery
    with gzip.open(rec["exports"]["refs"], "rt") as fh:
        assert f"<{y1}> <https://lux.collections.yale.edu/ns/refs> <{yc}> ." in fh.read()
    with gzip.open(rec["exports"]["records"], "rt") as fh:
        records = [json.loads(line) for line in fh]
    assert sorted(r["id"] for r in records) == sorted([y1, y2, yc])
    manifest = json.loads(Path(rec["exports"]["manifest"]).read_text())
    assert manifest["exported"] == 3 and manifest["deleted"] == 2
    assert rec["counts"]["exported"] == 3 and rec["counts"]["files"] == 6
    assert log.taken() == [] and len(rec["change_logs"]["done"]) == 1
    assert Path(rec["change_logs"]["done"][0]).exists()


def test_dry_run_lists_the_six_steps(tmp_path, capsys, monkeypatch):
    cfgs = make_configs(tmp_path / "inst")
    hdlr = update.CommandHandler(cfgs)
    prefix = str(tmp_path / "u")
    args, rest = entry.build_parser().parse_known_args(
        ["update", "--dry-run", "--prefix", prefix, "--max-workers", "3"])
    args.log = "INFO"
    steps = hdlr.process(args, rest)
    out = capsys.readouterr().out.splitlines()
    # the uploads' check first, then the six steps (no upload record, so no upload step)
    assert out[0].startswith("[check] ") and "upload --build-check --phases update" in out[0]
    assert [line.split("]")[0][1:] for line in out[1:]] == list(update.STEPS)
    work = f"{prefix}/work"
    assert f"merge --work-dir {work} --live-idmap" in out[4]
    assert "--max-workers 3" in out[4]
    assert f"update --step cascade --work-dir {work}" in out[5]
    assert f"update --step export --work-dir {work}" in out[6]
    assert [s for s, _ in steps] == list(update.STEPS)
    assert not Path(prefix).exists()
