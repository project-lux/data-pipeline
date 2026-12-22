"""A source's reconciliation indexes as artifacts (docs/artifacts.md, "Source
indexes"): the records derived from the ``indexes`` block, `SourceIndex`,
`IndexManager` making several at once, staleness (not for newer records),
the reconcile driver refusing on missing or out-of-date ones, the readers,
stand-ins, backup and restore, and ``lux config check``."""

import datetime
import hashlib
import json
import logging
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.config_store import artifact_problems, index_problems
from lux_pipeline.process.base.index_loader import IndexLoader, new_index
from lux_pipeline.process.base.reconciler import (LmdbReconciler, skip_unusable_indexes,
                                                  unusable_indexes)
from lux_pipeline.process.tasks.index_task import IndexManager
from lux_pipeline.storage.lmdb.index_build import open_index

from webui_fixtures import make_configs, make_installation  # noqa: E402

LABEL, IDS = "aat.reconcile_label", "aat.reconcile_id"


class PlainIndexLoader(IndexLoader):
    """Names are the records' ``_label``s, read as they are stored."""

    def acquire_record(self, rec):
        return {"data": rec["data"]}

    def extract_names(self, rec):
        return {rec["_label"]: 1} if rec.get("_label") else {}


class FileIndexLoader(IndexLoader):
    """A loader that reads files of its own: its identifier index whole."""
    builds_in_runs = False

    def build_whole(self, paths, map_size=2**30):
        idx = new_index(paths["reconcile_id"], map_size)
        idx.update({"http://file.org/1": ["f1", "Type"]})
        idx.close()


def edit_record(root, key, **changes):
    path = Path(root) / "config_cache" / f"{key}.json"
    rec = json.loads(path.read_text())
    rec.update(changes)
    path.write_text(json.dumps(rec))


def installation(tmp_path, loader=PlainIndexLoader, indexes=None, **extra):
    root = make_installation(tmp_path)
    edit_record(root, "aat", indexes=indexes or {"reconcile_label": {},
                                                 "reconcile_id": {"maxAgeDays": 30}},
                indexLoaderClass=f"{__name__}.{loader.__name__}",
                reconcilerClass="lux_pipeline.process.base.reconciler.LmdbReconciler", **extra)
    return root


RECORDS = {"300033618": {"type": "Type", "_label": "Paintings",
                         "equivalent": [{"id": "http://www.wikidata.org/entity/Q3305213"}]},
           "300015045": {"type": "Type", "_label": "watercolors", "equivalent": []},
           "300011021": {"type": "Material", "_label": "gold", "equivalent": []}}


def seeded(tmp_path, records=RECORDS, **kw):
    root = installation(tmp_path, **kw)
    cfgs = make_configs(root, instantiate=True)
    for ident, rec in records.items():
        cfgs.external["aat"]["datacache"][ident] = {"id": f"http://vocab.getty.edu/aat/{ident}",
                                                    **rec}
    return cfgs


def read(path):
    idx = open_index(str(path))
    try:
        return dict(idx.items())
    finally:
        idx.close()


def age(cfgs, name, days):
    """Make `name`'s manifest entry `days` days old."""
    cache = cfgs.artifacts_cache
    entry = cache.entry(name)
    made = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)
    entry["generated_at"] = made.isoformat(timespec="seconds")
    cache._write_entry(name, entry)


# --- the derived records -----------------------------------------------------------


def test_each_index_is_an_artifact_derived_from_the_source(tmp_path):
    cfgs = make_configs(installation(tmp_path))
    rec = cfgs.artifacts[LABEL]
    assert rec["derived_from"] == "aat" and rec["index"] == "reconcile_label"
    assert rec["files"] == ["aat.reconcile_label.lmdb"] and rec["sources"] == ["aat"]
    assert rec["maxAgeDays"] == 90 and "errorAgeDays" not in rec and rec["mapExponent"] == 30
    assert cfgs.artifacts[IDS]["maxAgeDays"] == 30
    assert cfgs.derived_artifacts == {LABEL: "aat", IDS: "aat"}
    assert cfgs.source_index_names("aat") == {"reconcile_label": LABEL, "reconcile_id": IDS}
    assert cfgs.index_path("aat", "reconcile_label") == str(
        Path(cfgs.indexes_dir) / "artifacts" / "aat.reconcile_label.lmdb")
    assert cfgs.index_path("ycba", "reconcile_label") == ""


def test_only_the_two_index_names_and_the_map_size_from_the_source(tmp_path):
    cfgs = make_configs(installation(tmp_path, indexes={"reconcile_label": {"mapExponent": 26},
                                                        "differents": {}, "reconcile_id": None},
                                     mapSizeExponent=33))
    assert cfgs.source_index_names("aat") == {"reconcile_label": LABEL}
    assert cfgs.artifacts[LABEL]["mapExponent"] == 26


def test_a_change_to_what_decides_the_index_changes_its_record(tmp_path):
    from lux_pipeline.artifacts.cache import record_sha256
    root = installation(tmp_path)
    before = record_sha256(make_configs(root).artifacts[LABEL])
    edit_record(root, "aat", namespace="http://vocab.getty.edu/aat2/")
    assert record_sha256(make_configs(root).artifacts[LABEL]) != before
    edit_record(root, "aat", namespace="http://vocab.getty.edu/aat/", merge_order=99)
    assert record_sha256(make_configs(root).artifacts[LABEL]) == before


def test_a_record_with_an_index_name_is_replaced_and_checked(tmp_path, caplog):
    root = installation(tmp_path)
    clash = {"type": "artifact", "name": LABEL, "generatorClass": "x.Y", "files": ["x.json"]}
    (root / "config_cache" / f"{LABEL}.json").write_text(json.dumps(clash))
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        cfgs = make_configs(root)
    assert cfgs.artifacts[LABEL]["derived_from"] == "aat"
    assert "has the name of aat's reconcile_label index" in caplog.text
    assert any("is the name of source aat's index" in p
               for p in artifact_problems(LABEL, clash, cfgs))


def test_the_indexes_block_is_checked():
    rec = {"name": "aat", "indexes": {"reconcile_label": {"path": "label_to_aat.lmdb",
                                                          "indexClass": "storage.x"},
                                      "labels": {}, "reconcile_id": {"maxAgeDays": -1, "mapExp": 3}}}
    problems = index_problems(rec)
    assert "indexes.reconcile_label.path is retired: the index is the artifact " \
           "aat.reconcile_label (<indexes_dir>/artifacts/aat.reconcile_label.lmdb)" in problems
    assert any(p.startswith("indexes.reconcile_label.indexClass is retired") for p in problems)
    assert any(p.startswith("indexes: labels is not an index name") for p in problems)
    assert any(p.startswith("indexes.reconcile_id.maxAgeDays should be a number") for p in problems)
    assert any(p.startswith("warning: indexes.reconcile_id.mapExp is not") for p in problems)
    assert any(p.startswith("indexes: no indexLoaderClass to make") for p in problems)
    assert index_problems({"indexes": {"reconcile_id": {}},
                           "indexLoaderClass": "process.base.index_loader.IndexLoader"}) == []
    assert index_problems({"indexes": []}) != []


# --- making one ----------------------------------------------------------------------


def test_source_index_makes_one_file_with_its_md5(tmp_path):
    cfgs = seeded(tmp_path)
    cache = cfgs.artifacts_cache
    entry = cache.make(LABEL)
    path = Path(cfgs.index_path("aat", "reconcile_label"))
    assert read(path) == {"paintings": ["300033618", "Type"], "watercolors": ["300015045", "Type"],
                          "gold": ["300011021", "Material"]}
    assert entry["files"] == [{"path": "aat.reconcile_label.lmdb", "size": path.stat().st_size,
                               "md5": hashlib.md5(path.read_bytes()).hexdigest(), "rows": 3}]
    assert entry["generator"] == "lux_pipeline.artifacts.indexes.SourceIndex"
    assert sorted(p.name for p in path.parent.iterdir()) == ["aat.reconcile_label.lmdb"]
    assert cache.stale(LABEL) is None
    assert cache.check(LABEL) == []


def test_newer_records_are_a_note_not_stale(tmp_path):
    cfgs = seeded(tmp_path)
    cache = cfgs.artifacts_cache
    cache.make(LABEL)
    age(cfgs, LABEL, 3)
    cache.close()
    row = next(r for r in cache.status() if r["name"] == LABEL)
    assert row["level"] is None and row["derived_from"] == "aat"
    assert row["note"] == "aat's datacache 3 days newer"


def test_age_and_a_changed_record_make_it_stale(tmp_path):
    cfgs = seeded(tmp_path)
    cache = cfgs.artifacts_cache
    cache.make(LABEL)
    age(cfgs, LABEL, 91)
    assert cache.stale(LABEL) == ("warning", "made 91 days ago, more than its maxAgeDays of 90")
    age(cfgs, LABEL, 0)
    cfgs.artifacts[LABEL]["basis"]["namespace"] = "http://elsewhere/"
    assert cache.stale(LABEL) == ("warning", "its configuration record changed since it was made")


def test_an_empty_datacache_is_refused(tmp_path):
    cfgs = seeded(tmp_path, records={})
    with pytest.raises(ArtifactError, match="datacache is empty"):
        cfgs.artifacts_cache.make(LABEL)


def test_the_manager_slices_the_source_and_merges_each_index(tmp_path):
    cfgs = seeded(tmp_path)
    cache = cfgs.artifacts_cache
    m = IndexManager(cfgs, 2, Namespace(), names=[LABEL, IDS])
    m.plan(cache)
    assert {n: p["how"] for n, p in m.plans.items()} == {LABEL: "runs", IDS: "runs"}
    for n in range(2):
        assert m._distributed(n, cfgs, lambda **kw: None) == {"made": {}, "failed": {}}
    built = m.merge_all()           # two indexes: a pool of two
    m.publish(cache, built, 1.0)
    assert m.summary() == {"made": [LABEL, IDS], "failed": {}}
    assert read(cfgs.index_path("aat", "reconcile_id")) == {
        "http://www.wikidata.org/entity/Q3305213": ["300033618", "Type"]}
    assert cache.entry(IDS)["files"][0]["rows"] == 1


def test_a_slice_not_written_fails_its_index_at_the_merge(tmp_path, caplog):
    cfgs = seeded(tmp_path)
    m = IndexManager(cfgs, 2, Namespace(), names=[LABEL])
    m.plan(cfgs.artifacts_cache)
    m._distributed(0, cfgs, lambda **kw: None)      # worker 1 never ran
    assert m.merge_all() == {}
    assert "have not finished their index runs" in m.failed[LABEL]


def test_lux_artifact_source_makes_its_indexes(tmp_path, monkeypatch):
    from lux_pipeline.cli.artifact import CommandHandler
    from lux_pipeline.process.tasks import _task_manager
    cfgs = seeded(tmp_path)
    monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda: cfgs)
    args = Namespace(command="artifact", engine="null", max_workers=0, my_worker=-1,
                     prefix=str(tmp_path / "run"), log="INFO", no_ui=True)
    CommandHandler(cfgs).process(args, ["--source", "aat"])
    assert cfgs.artifacts_cache.stale(LABEL) is None and cfgs.artifacts_cache.stale(IDS) is None
    assert (tmp_path / "run" / "w0.status").exists()
    leftover = [p.name for p in (Path(cfgs.indexes_dir) / "artifacts").iterdir()
                if p.name.startswith(".tmp-")]
    assert leftover == []
    with pytest.raises(ArtifactError, match="ycba has no indexes block"):
        CommandHandler(cfgs).process(args, ["--source", "ycba"])


def test_a_loader_reading_its_own_files_is_made_whole(tmp_path, monkeypatch):
    from lux_pipeline.process.tasks import _task_manager
    cfgs = seeded(tmp_path, loader=FileIndexLoader, indexes={"reconcile_id": {}})
    monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda: cfgs)
    m = IndexManager(cfgs, 3, Namespace(), names=[IDS])
    assert m.process(cfgs.artifacts_cache, engine="null") == {"made": [IDS], "failed": {}}
    assert read(cfgs.index_path("aat", "reconcile_id")) == {"http://file.org/1": ["f1", "Type"]}


# --- reconcile -----------------------------------------------------------------------


def test_reconcile_refuses_missing_and_out_of_date_indexes(tmp_path):
    cfgs = seeded(tmp_path)
    cache = cfgs.artifacts_cache
    assert unusable_indexes(cfgs) == [("aat", "name", LABEL, "never made"),
                                      ("aat", "id", IDS, "never made")]
    cache.make(LABEL)
    cache.make(IDS)
    assert unusable_indexes(cfgs) == []
    age(cfgs, IDS, 31)
    assert unusable_indexes(cfgs) == [
        ("aat", "id", IDS, "made 31 days ago, more than its maxAgeDays of 30")]


def test_a_stand_in_is_usable_and_counted(tmp_path):
    from lux_pipeline.storage.lmdb.base import TabLmdb
    cfgs = seeded(tmp_path)
    old = tmp_path / "label_to_aat.lmdb"
    idx = TabLmdb.open(str(old), "c", map_size=2**20)     # an index made before: a directory
    idx.update({"gold": ["300011021", "Material"]})
    idx.close()
    entry = cfgs.artifacts_cache.stand_in(LABEL, {"aat.reconcile_label.lmdb": str(old / "data.mdb")})
    assert entry["files"][0]["rows"] == 1 and entry["stand_in"]
    assert [u[2] for u in unusable_indexes(cfgs)] == [IDS]
    assert read(cfgs.index_path("aat", "reconcile_label")) == {"gold": ["300011021", "Material"]}
    with pytest.raises(ArtifactError, match="is not an LMDB file"):
        cfgs.artifacts_cache.stand_in(IDS, {"aat.reconcile_id.lmdb": __file__})


def test_skipping_turns_off_only_the_unusable_index(tmp_path):
    cfgs = seeded(tmp_path)
    cfgs.artifacts_cache.make(IDS)
    r = cfgs.external["aat"]["reconciler"]
    assert isinstance(r, LmdbReconciler)
    assert skip_unusable_indexes([r, object()], cfgs) == [("aat", "name", LABEL)]
    assert r.name_index is None
    assert r.id_index.get("http://www.wikidata.org/entity/Q3305213") == ["300033618", "Type"]


def test_a_stale_index_is_logged_once_as_it_is_opened(tmp_path, caplog):
    from lux_pipeline.artifacts import cache as cache_mod
    cfgs = seeded(tmp_path)
    cfgs.artifacts_cache.make(LABEL)
    age(cfgs, LABEL, 100)
    cache_mod._warned.clear()
    r = LmdbReconciler(dict(cfgs.external["aat"]))
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert r.name_index.get("gold") == ["300011021", "Material"]
    assert "index aat.reconcile_label is stale (warning: made 100 days ago" in caplog.text


# --- the stores commands ----------------------------------------------------------------


def test_backup_and_restore_keep_the_file_and_its_entry(tmp_path):
    from lux_pipeline.cli.backup import index_file
    from lux_pipeline.process.backup import Backup
    cfgs = seeded(tmp_path)
    cache = cfgs.artifacts_cache
    made = cache.make(LABEL)
    out = tmp_path / "backup"
    backup = Backup.new(str(out))
    entry = backup.add(index_file(cfgs, "aat", "reconcile_label"), "index", "aat",
                       index="reconcile_label")
    assert entry["rows"] == 3 and backup.verify(entry) == []
    Path(cfgs.index_path("aat", "reconcile_label")).unlink()
    manifest = json.loads(Path(cache.manifest_path).read_text())
    del manifest[LABEL]
    Path(cache.manifest_path).write_text(json.dumps(manifest))
    assert cache.stale(LABEL) == ("error", "never made")
    target = index_file(cfgs, "aat", "reconcile_label")
    assert len(target) == 0
    assert backup.restore(target, entry) == 3
    assert cache.entry(LABEL) == made and cache.stale(LABEL) is None
    assert cache.check(LABEL) == []


def test_targets_counts_and_clear_use_the_index_artifacts(tmp_path):
    from lux_pipeline.cli import _targets as targets
    from lux_pipeline.cli.clear import CommandHandler as Clear
    from lux_pipeline.cli.counts import count_indexes
    cfgs = seeded(tmp_path)
    cfgs.artifacts_cache.make(LABEL)
    found = targets.indexes(cfgs, "aat")
    assert found == [("external", "aat", "reconcile_label", cfgs.index_path("aat", "reconcile_label")),
                     ("external", "aat", "reconcile_id", cfgs.index_path("aat", "reconcile_id"))]
    rows, total = count_indexes([(g, s, i, p) for g, s, i, p in found])
    assert [r[3] for r in rows] == [3, None] and total == 3
    Clear(cfgs).clear_indexes([("aat", p) for _, _, _, p in found])
    assert not Path(found[0][3]).exists()


def test_old_index_files_are_listed_with_what_to_do_first(tmp_path):
    """docs/artifacts.md, "Moving the files": the files the indexes were,
    left in indexes_dir, are listed by testinstall (a warning) with what
    to do before deleting each; nothing else there is."""
    from lux_pipeline.artifacts.indexes import old_index_files
    from lux_pipeline.cli import testinstall
    from lux_pipeline.storage.lmdb.base import TabLmdb
    cfgs = seeded(tmp_path)
    h = testinstall.CommandHandler(None)
    h.cfgs = cfgs
    assert h.check_old_indexes() == f"none in {cfgs.indexes_dir}"

    top = Path(cfgs.indexes_dir)
    for name in ("label_to_aat.lmdb", "id_to_aat.lmdb", "id_to_viaf.lmdb"):
        idx = TabLmdb.open(str(top / name), "c", map_size=2**20)
        idx.update({"gold": ["300011021", "Material"]})
        idx.close()
    (top / "global_diffs.lmdb").mkdir()
    (top / "global_diffs.lmdb" / "data.mdb").write_bytes(b"x" * 10)
    (top / "yuid_personname.lmdb").mkdir()                 # still read by the merged mapper
    (top / "label_to_aat.json").write_text("{}")            # not an index
    cfgs.artifacts_cache.stand_in(LABEL, {"aat.reconcile_label.lmdb":
                                          str(top / "label_to_aat.lmdb" / "data.mdb")})

    found = {Path(f["path"]).name: f for f in old_index_files(cfgs)}
    assert list(found) == ["global_diffs.lmdb", "id_to_aat.lmdb", "id_to_viaf.lmdb",
                           "label_to_aat.lmdb"]
    assert (found["label_to_aat.lmdb"]["artifact"], found["label_to_aat.lmdb"]["published"]) == \
        (LABEL, True)
    assert (found["id_to_aat.lmdb"]["artifact"], found["id_to_aat.lmdb"]["made"]) == (IDS, False)
    assert found["id_to_aat.lmdb"]["from_file"] == str(top / "id_to_aat.lmdb" / "data.mdb")
    assert found["id_to_viaf.lmdb"]["artifact"] is None     # viaf is not configured here
    assert found["global_diffs.lmdb"]["artifact"] is None
    assert all(f["bytes"] > 0 for f in found.values())

    with pytest.raises(testinstall.Advice) as advice:
        h.check_old_indexes()
    text = str(advice.value)
    assert text.startswith(f"4 old index files in {cfgs.indexes_dir}, ")
    assert "global_diffs.lmdb (" in text and "; nothing reads it)" in text
    assert f"{LABEL} was published from it" in text
    assert (f"{IDS} is not made: make it, or publish this as it is with lux artifact --type "
            f"{IDS} --from-file {top / 'id_to_aat.lmdb' / 'data.mdb'}") in text
    assert text.endswith("Delete each once its index is made or published")

    cfgs.artifacts_cache.make(IDS)
    assert f"{IDS} is made)" in str(pytest.raises(testinstall.Advice, h.check_old_indexes).value)
