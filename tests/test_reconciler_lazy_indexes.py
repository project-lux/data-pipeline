"""The reconcilers open their indexes on first use, not in __init__, so a
source can be instantiated before its index artifact is made; a missing
configured index still fails loudly, at first access. The paths come from
`Config.index_path` (docs/artifacts.md, "Source indexes")."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.process.base import reconciler as rmod
from lux_pipeline.process.base.reconciler import LmdbReconciler
from lux_pipeline.sources.lux.final.reconciler import GlobalReconciler

from index_stubs import new_index  # noqa: E402


class Configs:
    """What a reconciler reads of the configuration: its index paths."""
    debug_reconciliation = False

    def __init__(self, **paths):
        self.paths = paths
        self.artifacts = {}
        self.warned = []

    def index_path(self, source, index, warn=False):
        if warn:
            self.warned.append((source, index))
        return self.paths.get(index, "")


def config(name="aat", **paths):
    return {"name": name, "namespace": "http://vocab.getty.edu/aat/",
            "all_configs": Configs(**paths)}


def built(path):
    idx = new_index(str(path), 2**20)
    idx["gold"] = ["300011021", "Material"]
    idx.close()
    return str(path)


@pytest.fixture(autouse=True)
def _no_retry_sleep(monkeypatch):
    monkeypatch.setattr(rmod.time, "sleep", lambda s: None)


def test_missing_index_does_not_block_construction_but_fails_loudly_on_use(tmp_path):
    missing = str(tmp_path / "aat.reconcile_label.lmdb")
    r = LmdbReconciler(config(reconcile_label=missing))
    assert r.id_index is None                      # not configured
    with pytest.raises(RuntimeError, match="Could not open name index .*aat.reconcile_label.lmdb "
                                           "for aat") as info:
        r.name_index
    assert "Reconciliation would silently be disabled" in str(info.value)
    # should_reconcile by name reaches the same loud failure, never a silent False
    with pytest.raises(RuntimeError):
        r.should_reconcile({"data": {"type": "Type", "identified_by": []}}, "name")


def test_index_opens_once_on_first_use_and_is_read(tmp_path):
    cfg = config(reconcile_label=built(tmp_path / "aat.reconcile_label.lmdb"))
    r = LmdbReconciler(cfg)
    assert cfg["all_configs"].warned == []         # nothing read at construction
    first = r.name_index
    assert first is r.name_index
    assert r.name_index.get("gold") == ["300011021", "Material"]
    assert r.should_reconcile({"data": {"type": "Material", "identified_by": []}}, "name") is True
    # its state is checked once, as it is opened
    assert cfg["all_configs"].warned == [("aat", "reconcile_label")]


def test_indexes_stay_assignable(tmp_path):
    r = LmdbReconciler(config(reconcile_label=str(tmp_path / "nope.lmdb")))
    r.name_index = {"x": ["1", "Type"]}
    r.id_index = {}
    assert r.name_index == {"x": ["1", "Type"]} and r.id_index == {}
    # built without __init__ (as the determinism tests do) and assigned
    r = object.__new__(LmdbReconciler)
    r.name_index = {"y": ["2", "Type"]}
    assert r.name_index == {"y": ["2", "Type"]} and r.id_index is None


def test_global_reconciler_without_pairs_has_none(tmp_path, caplog):
    r = GlobalReconciler(config(name="merged"))
    assert "No pairs artifact" in caplog.text
    assert r.reconcile("http://x.org/1", "uri") == set()
    assert r.reconcile("http://x.org/1", "diffs") == set()
    assert r.reconcile("http://x.org/1", "name") is None
