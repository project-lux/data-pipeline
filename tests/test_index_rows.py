"""An index fed by the load (docs/artifacts.md, "Read the big files once"):
a loader listing an index in ``index_rows`` writes its rows as ``lux load``
reads the dump (`LoadRows`, a set per load run, complete when every slice
is done), and the index artifact is merged from the newest complete set,
with no index loader; no complete set is an error naming ``lux load``, and
a newer one makes the index stale. On the W00 installation, with a loader
of this module's."""

import json
import logging
import os
import sys
from argparse import Namespace
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.indexes import LoadRows, latest_load_rows, load_rows
from lux_pipeline.cli import _entry as entry
from lux_pipeline.config_checks import SourceCheck
from lux_pipeline.process.base.loader import Loader
from lux_pipeline.process.tasks.index_task import IndexManager
from lux_pipeline.process.tasks.load_task import LoadManager
from lux_pipeline.storage.lmdb.index import LoadedRows, open_index
from webui_fixtures import make_configs, make_installation, use_installation

LOGGER = logging.getLogger("lux_pipeline")
IDS = "ulan.reconcile_id"
SOURCES = ("ycba", "aat", "ulan")
# what the loader below loads: (identifier, the keys it gives the index)
DUMP = [("500000003", ["isni:1", "lcnaf:n2"]), ("500000001", ["isni:1"]),
        ("500000002", ["lcnaf:n2", "wikidata:Q3"]), ("500000004", [])]


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield
    LOGGER.handlers[:], LOGGER.level = saved


class RowsLoader(Loader):
    """A loader that writes its own rows: its slice of `DUMP` into the
    datacache, and the identifier index's rows as it goes; the record's
    ``fail`` makes it raise half way."""

    index_rows = ("reconcile_id",)

    def process(self, overwrite=True):
        return self.load(self.my_slice, self.max_slice)

    def load(self, slicen=None, maxSlice=None):
        slices = maxSlice or 1
        with self.index_row_writers(slicen, maxSlice) as rows:
            for n, (ident, keys) in enumerate(DUMP):
                if n % slices != (slicen or 0):
                    continue
                self.out_cache[ident] = {"id": f"http://vocab.getty.edu/ulan/{ident}",
                                         "type": "Person"}
                for key in keys:
                    rows.add("reconcile_id", key, ident)
                if self.config.get("fail"):
                    raise RuntimeError("the dump is cut short")


def installation(tmp_path, **extra):
    root = make_installation(tmp_path, sources=SOURCES)
    path = Path(root) / "config_cache" / "ulan.json"
    rec = json.loads(path.read_text())
    rec.pop("indexLoaderClass", None)
    rec.update({"loaderClass": f"{__name__}.RowsLoader", "indexes": {"reconcile_id": {}},
                "reconcilerClass": "lux_pipeline.process.base.reconciler.LmdbReconciler"},
               **extra)
    for key in ("input_files", "dumpFileType"):
        rec.pop(key, None)
    path.write_text(json.dumps(rec))
    return root


def configs(tmp_path, **extra):
    return make_configs(installation(tmp_path, **extra), sources=SOURCES, instantiate=True)


def load(cfgs, run, slices=2, only=None, fail=False):
    """Run the loader's slices as `lux load` would, into load run `run`."""
    ldr = cfgs.external["ulan"]["loader"]
    ldr.config["fail"] = fail
    for n in range(slices) if only is None else only:
        ldr.rows_run = {"run": run, "prefix": f"/logs/{run}", "started": f"2026-12-11T0{run[-1]}"}
        try:
            ldr.load(n, slices)
        except RuntimeError:
            if not fail:
                raise
    ldr.config["fail"] = False


def read(path):
    idx = open_index(str(path))
    try:
        return dict(idx.items())
    finally:
        idx.close()


# --- the rows a load writes ----------------------------------------------------------


def test_a_load_writes_a_complete_set_of_rows(tmp_path):
    cfgs = configs(tmp_path)
    load(cfgs, "load-1")
    assert load_rows(cfgs, "ulan", "reconcile_id").root == os.path.join(cfgs.indexes_dir, "artifacts", ".rows", IDS)
    rows = latest_load_rows(cfgs, "ulan", "reconcile_id")
    directory = rows.directory
    assert os.path.basename(directory) == "load-1"
    assert rows.record == {"run": "load-1", "prefix": "/logs/load-1", "started": "2026-12-11T01",
                           "slices": 2, "source": "ulan", "index": "reconcile_id"}
    assert sorted(f for f in os.listdir(directory) if f.endswith(".done")) == [
        "w0000.done", "w0001.done"]
    assert set(cfgs.external["ulan"]["datacache"].iter_keys()) == {d[0] for d in DUMP}


def test_a_set_with_a_slice_missing_or_failed_is_not_complete(tmp_path):
    cfgs = configs(tmp_path)
    load(cfgs, "load-1", only=[0])
    assert latest_load_rows(cfgs, "ulan", "reconcile_id") is None
    load(cfgs, "load-1", only=[1], fail=True)
    [rows] = load_rows(cfgs, "ulan", "reconcile_id").all()
    assert not rows.complete()
    # the slice run again completes it
    load(cfgs, "load-1", only=[1])
    assert latest_load_rows(cfgs, "ulan", "reconcile_id").directory == rows.directory


def test_a_newer_complete_set_replaces_the_older_ones(tmp_path):
    cfgs = configs(tmp_path)
    sets = load_rows(cfgs, "ulan", "reconcile_id")
    load(cfgs, "load-1")
    load(cfgs, "load-2", only=[0])          # not complete: load-1 stays
    assert [s.run for s in sets.all()] == ["load-1", "load-2"]
    assert sets.latest().run == "load-1"
    load(cfgs, "load-2", only=[1])
    assert [s.run for s in sets.all()] == ["load-2"]


def test_a_key_too_long_for_lmdb_is_dropped(tmp_path, caplog):
    cfgs = configs(tmp_path)
    run = {"run": "load-1", "prefix": None, "started": "2026-12-11T01"}
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        with LoadRows(cfgs, "ulan", ["reconcile_id"], run) as rows:
            rows.add("reconcile_id", "x" * 600, "1")
            rows.add("reconcile_id", "ok", "2")
            rows.add("reconcile_id", "", "3")
    assert "1 index rows dropped" in caplog.text
    latest_load_rows(cfgs, "ulan", "reconcile_id").merge(str(tmp_path / "x.lmdb"), 2**30)
    assert read(tmp_path / "x.lmdb") == {"ok": "2"}


def test_an_index_the_source_does_not_configure_gets_no_rows(tmp_path):
    cfgs = configs(tmp_path, indexes={"reconcile_label": {}},
                   indexLoaderClass="lux_pipeline.process.base.index_loader.IndexLoader")
    load(cfgs, "load-1")
    assert not os.path.exists(load_rows(cfgs, "ulan", "reconcile_id").root)


def test_lux_load_names_the_run_for_its_prefix():
    run = LoadManager.new_rows_run("/logs/load-20261211T010203")
    assert run["run"] == "load-20261211T010203" and run["prefix"] == "/logs/load-20261211T010203"
    assert LoadManager.new_rows_run(None)["run"].startswith("load-")


def test_lux_load_writes_the_rows(tmp_path, monkeypatch):
    root = installation(tmp_path)
    use_installation(monkeypatch, root, sources=SOURCES)
    prefix = tmp_path / "logs" / "load-x"
    assert entry.run(["--engine", "null", "--max-workers", "1", "--prefix", str(prefix),
                      "load", "--source", "ulan", "--no-ui"]) == 0
    cfgs = make_configs(root, sources=SOURCES)
    record = latest_load_rows(cfgs, "ulan", "reconcile_id").record
    assert record["run"] == "load-x" and record["prefix"] == str(prefix)
    assert record["slices"] == 1


# --- the index merged from them ------------------------------------------------------


def test_the_index_is_merged_from_the_newest_complete_set(tmp_path):
    cfgs = configs(tmp_path)
    load(cfgs, "load-1")
    cache = cfgs.artifacts_cache
    entry_ = cache.artifact(IDS).make()
    # the smallest identifier wins a key, whatever the slices; values are bare ids
    assert read(cfgs.index_path("ulan", "reconcile_id")) == {
        "isni:1": "500000001", "lcnaf:n2": "500000002", "wikidata:Q3": "500000002"}
    assert entry_["from"] == {"rows": "load-1", "load": "/logs/load-1",
                              "loaded": "2026-12-11T01", "slices": 2}
    assert entry_["files"][0]["rows"] == 3
    # the rows stay, so it can be made again without a load
    assert latest_load_rows(cfgs, "ulan", "reconcile_id") is not None
    assert cache.artifact(IDS).stale() is None


def test_no_complete_rows_is_an_error_naming_lux_load(tmp_path):
    cfgs = configs(tmp_path)
    cache = cfgs.artifacts_cache
    # loaded, but by no load that wrote rows (before PR 4, or by hand)
    cfgs.external["ulan"]["datacache"]["500000001"] = {"id": "x", "type": "Person"}
    why = "no complete reconcile_id rows from a load of ulan: lux load --source ulan"
    assert why in cache.artifact(IDS).cannot_make()
    with pytest.raises(ArtifactError, match=why):
        cache.artifact(IDS).make()
    load(cfgs, "load-1", only=[0])
    assert why in cache.artifact(IDS).cannot_make()
    load(cfgs, "load-1", only=[1])
    assert cache.artifact(IDS).cannot_make() == []


def test_newer_rows_make_the_index_stale(tmp_path):
    cfgs = configs(tmp_path)
    cache = cfgs.artifacts_cache
    load(cfgs, "load-1")
    cache.artifact(IDS).make()
    load(cfgs, "load-2", only=[0])          # still being written: not yet
    assert cache.artifact(IDS).stale() is None
    load(cfgs, "load-2", only=[1])
    assert cache.artifact(IDS).stale() == ("warning", "the load load-2 wrote newer reconcile_id "
                                           "rows since it was made")
    # a reader's check does not look
    assert cache.artifact(IDS, check_sources=False).stale() is None
    cache.artifact(IDS).make()
    assert cache.artifact(IDS).stale() is None
    assert cache.artifact(IDS).entry["from"]["rows"] == "load-2"


def test_the_manager_merges_rows_without_workers(tmp_path):
    cfgs = configs(tmp_path)
    load(cfgs, "load-1")
    cache = cfgs.artifacts_cache
    m = IndexManager(cfgs, 4, Namespace(), names=[IDS])
    called = []
    m._distributed = lambda *a: called.append(a)
    assert m.process(cache, "mp", None) == {"made": [IDS], "failed": {}}
    assert called == [] and m.plans[IDS]["rows"].run == "load-1"
    assert cache.artifact(IDS).entry["from"]["rows"] == "load-1"
    assert read(cfgs.index_path("ulan", "reconcile_id"))["isni:1"] == "500000001"


def test_the_manager_fails_an_index_with_no_rows(tmp_path):
    cfgs = configs(tmp_path)
    m = IndexManager(cfgs, 2, Namespace(), names=[IDS])
    result = m.process(cfgs.artifacts_cache, "mp", None)
    assert result["made"] == [] and "lux load --source ulan" in result["failed"][IDS]


def test_lux_artifact_makes_it(tmp_path, monkeypatch):
    root = installation(tmp_path)
    cfgs = make_configs(root, sources=SOURCES, instantiate=True)
    load(cfgs, "load-1")
    use_installation(monkeypatch, root, sources=SOURCES)
    assert entry.run(["artifact", "--no-ui", "--source", "ulan"]) == 0
    manifest = json.loads((Path(root) / "data/files/artifacts/manifest.json").read_text())
    assert manifest[IDS]["from"]["rows"] == "load-1"


# --- lux config check ----------------------------------------------------------------


def test_a_load_fed_index_needs_no_index_loader(tmp_path):
    rec = {"name": "ulan", "loaderClass": f"{__name__}.RowsLoader",
           "indexes": {"reconcile_id": {}}}
    # the loader is outside lux_pipeline: found under the configuration's roots
    cfgs = SimpleNamespace(extension_roots=[__name__])
    assert SourceCheck(None, rec, cfgs).index_problems() == []
    # with none listed it is not imported, so it writes no rows
    assert SourceCheck(None, rec).index_problems() == [
        "indexes: no indexLoaderClass to make reconcile_id (the loader does not write its rows "
        "as it loads)"]
    assert SourceCheck(None, dict(rec, indexLoaderClass="x.Y"), cfgs).index_problems() == [
        "warning: indexLoaderClass is not used: the loader writes every index's rows as it "
        "loads"]
    assert SourceCheck(None, dict(rec, indexes={"reconcile_id": {}, "reconcile_label": {}}),
                       cfgs).index_problems() == [
        "indexes: no indexLoaderClass to make reconcile_label (the loader does not write its "
        "rows as it loads)"]


def test_the_rows_record_is_read_back(tmp_path):
    cfgs = configs(tmp_path)
    load(cfgs, "load-1")
    assert latest_load_rows(cfgs, "ulan", "reconcile_id").slices == 2
    nowhere = LoadedRows(str(tmp_path / "nowhere"))
    assert nowhere.record is None and not nowhere.complete()


def test_backup_and_restore_take_the_rows_with_the_index(tmp_path):
    import shutil
    from lux_pipeline.cli.backup import index_file
    from lux_pipeline.process.backup import Backup
    cfgs = configs(tmp_path)
    cache = cfgs.artifacts_cache
    load(cfgs, "load-1")
    made = cache.artifact(IDS).make()
    out = tmp_path / "backup"
    backup = Backup.new(str(out))
    entry = backup.add(index_file(cfgs, "ulan", "reconcile_id"), "index", "ulan",
                       index="reconcile_id")
    assert entry["extra"]["rows"] == "load-1" and len(entry["files"]) == 2
    assert backup.verify(entry) == []
    # the disk lost: the index, its entry and the rows
    Path(cfgs.index_path("ulan", "reconcile_id")).unlink()
    shutil.rmtree(load_rows(cfgs, "ulan", "reconcile_id").root)
    manifest = json.loads(Path(cache.manifest_path).read_text())
    del manifest[IDS]
    Path(cache.manifest_path).write_text(json.dumps(manifest))
    assert backup.restore(index_file(cfgs, "ulan", "reconcile_id"), entry) == 3
    assert cache.artifact(IDS).entry == made and cache.artifact(IDS).stale() is None
    # and it can be made again from the rows restored, with no load
    assert latest_load_rows(cfgs, "ulan", "reconcile_id").run == "load-1"
    cache.artifact(IDS).make()
    assert cache.check(IDS) == []


def test_lux_artifact_lists_the_rows_size(tmp_path):
    from lux_pipeline.cli._artifact_listing import Listing
    cfgs = configs(tmp_path)
    load(cfgs, "load-1")
    row = {r["name"]: r for r in cfgs.artifacts_cache.status()}[IDS]
    assert row["load_rows"]["run"] == "load-1" and row["load_rows"]["bytes"] > 0
    assert row["load_rows"]["slices"] == 2
    assert any("[rows of load-1: " in line for line in Listing([row]).lines())


def test_a_stand_in_with_no_rows_is_left_by_stale(tmp_path, monkeypatch, caplog):
    """The migration: the index there was, published as a stand-in, waits for
    the next load; ``lux artifact --stale`` (the build's artifacts phase)
    leaves it, as making it again cannot mend it."""
    root = installation(tmp_path)
    cfgs = make_configs(root, sources=SOURCES, instantiate=True)
    cfgs.external["ulan"]["datacache"]["500000001"] = {"id": "x", "type": "Person"}
    old = tmp_path / "old.lmdb"
    from index_stubs import new_index
    idx = new_index(str(old), 2**20)
    idx.update({"isni:1": "500000001"})
    idx.close()
    cfgs.artifacts_cache.artifact(IDS).stand_in({"ulan.reconcile_id.lmdb": str(old)})
    use_installation(monkeypatch, root, sources=SOURCES)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert entry.run(["artifact", "--no-ui", "--stale"]) == 0
    assert "artifact ulan.reconcile_id left as it is (warning" in caplog.text
    assert "lux load --source ulan" in caplog.text


def test_an_error_stale_cannot_mend_fails_after_the_rest(tmp_path, monkeypatch, capsys):
    root = installation(tmp_path)
    (Path(root) / "config_cache" / "other.json").write_text(json.dumps(
        {"name": "other", "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
         "files": ["other.txt"], "rows": 1}))
    cfgs = make_configs(root, sources=SOURCES, instantiate=True)
    cfgs.external["ulan"]["datacache"]["500000001"] = {"id": "x", "type": "Person"}
    use_installation(monkeypatch, root, sources=SOURCES)
    assert entry.run(["artifact", "--no-ui", "--stale"]) == 1
    assert "not made: ulan.reconcile_id" in capsys.readouterr().err
    manifest = json.loads((Path(root) / "data/files/artifacts/manifest.json").read_text())
    assert "other" in manifest and IDS not in manifest


def test_a_key_at_the_limit_is_kept(tmp_path):
    from lux_pipeline.storage.lmdb.base import MAX_KEY_BYTES

    cfgs = configs(tmp_path)
    run = {"run": "load-1", "prefix": None, "started": "2026-12-11T01"}
    with LoadRows(cfgs, "ulan", ["reconcile_id"], run) as rows:
        rows.add("reconcile_id", "x" * MAX_KEY_BYTES, "1")
        rows.add("reconcile_id", "y" * (MAX_KEY_BYTES + 1), "2")
    latest_load_rows(cfgs, "ulan", "reconcile_id").merge(str(tmp_path / "x.lmdb"), 2**30)
    assert read(tmp_path / "x.lmdb") == {"x" * MAX_KEY_BYTES: "1"}
