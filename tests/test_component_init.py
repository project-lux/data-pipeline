"""The configured components' base classes chain their __init__s through
super() to `Component` (process/base/component.py): a class with several of
them as bases runs every base's __init__ once, with one super().__init__."""

from types import SimpleNamespace

import pytest

from lux_pipeline.process.base.component import Component
from lux_pipeline.process.base.fetcher import Fetcher
from lux_pipeline.process.base.loader import Loader
from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.process.base.reconciler import LmdbReconciler, Reconciler
from lux_pipeline.sources.wikidata.base import WdConfigManager
from lux_pipeline.sources.wikidata.loader import WdLoader
from lux_pipeline.sources.wikidata.mapper import WdMapper
from lux_pipeline.sources.wikidata.reconciler import WdReconciler


def config():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}},
                           allow_network=False, debug_reconciliation=False, dumps_dir="",
                           index_path=lambda source, index: "")
    return {"name": "wikidata", "namespace": "http://www.wikidata.org/entity/",
            "fetch": "https://www.wikidata.org/wiki/Special:EntityData/{identifier}.json",
            "all_configs": cfgs, "datacache": {}, "acquirer": None}


@pytest.fixture
def order(monkeypatch):
    """Which bases' __init__ bodies ran, in order (each wrapped: the chain
    still runs, then the name is noted)."""
    seen = []
    for cls in (Mapper, Fetcher, Loader, Reconciler, LmdbReconciler, WdConfigManager):
        orig = cls.__dict__["__init__"]

        def wrapped(self, config, _orig=orig, _name=cls.__name__):
            _orig(self, config)
            seen.append(_name)
        monkeypatch.setattr(cls, "__init__", wrapped)
    return seen


@pytest.mark.parametrize("cls, bases_run, attrs", [
    # today's order for the two with the config manager first; WdLoader's
    # three now run Loader, WdConfigManager, Fetcher: no attribute two of
    # them set differs (config, configs and name come from the same record)
    (WdMapper, ["WdConfigManager", "Mapper"], ["property_to_source", "process_langs", "precision_map"]),
    (WdReconciler, ["WdConfigManager", "Reconciler", "LmdbReconciler"], ["property_to_source", "debug_graph", "_indexes", "ext_hash"]),
    (WdLoader, ["Loader", "WdConfigManager", "Fetcher"], ["property_to_source", "fetch_uri", "out_cache", "_modified"]),
])
def test_one_super_call_runs_every_base_once(order, cls, bases_run, attrs):
    c = config()
    obj = cls(c)
    assert order == bases_run
    for a in attrs:
        assert hasattr(obj, a), a
    assert obj.config is c and obj.configs is c["all_configs"]


def test_a_single_base_component_chains_to_the_root(order):
    Mapper(config())
    assert order == ["Mapper"]


def test_the_root_ends_the_chain():
    assert Component.__init__(object.__new__(Component), {}) is None
    for cls in (Mapper, Fetcher, Loader, Reconciler, WdConfigManager):
        assert cls.__mro__[-2] is Component, cls
