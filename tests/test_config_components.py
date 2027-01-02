"""`Config.instantiate` builds a source's components from one table
(`config_schema.COMPONENTS`): which class each is, what it is given, and
the order they are built in. The expectations here were recorded from the
hand-written blocks the table replaced."""

import pytest

from lux_pipeline import config as config_module
from lux_pipeline import config_schema as schema
from webui_fixtures import make_configs

P = "process.base."
PG = "storage.cache.postgres."


class Built:
    def __init__(self, path):
        self.path = path
        self.networkmap = None


@pytest.fixture
def cfgs(tmp_path, monkeypatch):
    """A `Config` whose classes are stand-ins: ``cfgs.built`` lists, in
    order, ``(class path, given)`` for each one made, `given` "source" for
    the source's own configuration and "cache" for a copy with the cache
    defaults merged in."""
    cfgs = make_configs(tmp_path)
    cfgs.defaults["cache"] = {**cfgs.defaults.get("cache", {}), "a_cache_default": 1}
    cfgs.built = []

    def fake_import(path, roots=()):
        if not path:
            return None

        def build(cfg):
            given = "cache" if "a_cache_default" in cfg else "map" if "storeClass" in cfg else "source"
            if given != "map":
                cfgs.built.append((path, given))
            return Built(path)
        return build
    monkeypatch.setattr(config_module, "importObject", fake_import)
    return cfgs


def add(cfgs, group, name, **keys):
    getattr(cfgs, group)[name] = {"name": name, "type": group, "namespace": f"https://{name}/",
                                  **keys}
    cfgs.built.clear()
    return cfgs.instantiate(name, group)


COMPONENTS = ("datacache", "fetcher", "reconciler", "indexLoader", "harvester", "recordcache",
              "mapper", "loader", "downloader", "acquirer", "tester")


def paths(cfg):
    return {k: (cfg[k].path if cfg[k] is not None else None) if k in cfg else "ABSENT"
            for k in COMPONENTS}


def test_an_internal_source_with_nothing_named_gets_the_defaults_in_order(cfgs):
    cfg = add(cfgs, "internal", "unit", fetch="https://unit/{identifier}")
    assert cfgs.built == [
        (PG + "DataCache", "cache"), (P + "fetcher.Fetcher", "source"),
        (P + "harvester.ASHarvester", "source"), (PG + "InternalRecordCache", "cache"),
        (P + "mapper.Mapper", "source"), (P + "loader.Loader", "source"),
        (P + "downloader.BaseDownloader", "source"), (P + "acquirer.Acquirer", "source")]
    assert paths(cfg) == {
        "datacache": PG + "DataCache", "fetcher": P + "fetcher.Fetcher", "reconciler": None,
        "indexLoader": None, "harvester": P + "harvester.ASHarvester",
        "recordcache": PG + "InternalRecordCache", "mapper": P + "mapper.Mapper",
        "loader": P + "loader.Loader", "downloader": P + "downloader.BaseDownloader",
        "acquirer": P + "acquirer.Acquirer", "tester": None}
    assert cfg["all_configs"] is cfgs
    assert cfg["fetcher"].networkmap is cfgs.map_stores["networkmap"]["store"]


def test_an_external_source_names_its_own_and_has_no_harvester_by_default(cfgs):
    named = {f"{k}Class": f"x.{k}.K" for k in COMPONENTS}
    cfg = add(cfgs, "external", "auth", fetch="https://auth/{identifier}", **named)
    assert [p for p, _ in cfgs.built] == [f"x.{k}.K" for k in COMPONENTS]
    assert [g for _, g in cfgs.built] == ["cache", "source", "source", "source", "source", "cache",
                                          "source", "source", "source", "source", "source"]
    assert paths(cfg) == {k: f"x.{k}.K" for k in COMPONENTS}

    cfg = add(cfgs, "external", "plain", fetch="https://plain/{identifier}")
    assert cfg["harvester"] is None
    assert cfg["recordcache"].path == PG + "ExternalRecordCache"


def test_no_fetch_template_no_fetcher(cfgs):
    for fetch in ({}, {"fetch": None}):
        cfg = add(cfgs, "external", "dumped", **fetch)
        assert "fetcher" not in cfg
        assert P + "fetcher.Fetcher" not in [p for p, _ in cfgs.built]
    cfg = add(cfgs, "external", "empty", fetch="")
    assert cfg["fetcher"].path == P + "fetcher.Fetcher"      # only null says none


def test_a_fetcher_needs_its_network_map(cfgs):
    with pytest.raises(ValueError, match="references network map store that does not exist: nope"):
        add(cfgs, "external", "lost", fetch="https://lost/{identifier}", networkmap_name="nope")


def test_a_results_record_has_no_harvester_and_may_have_no_recordcache(cfgs):
    cfg = add(cfgs, "results", "made", harvesterClass="x.harvester.K", recordcacheClass=None,
              acquirerClass=None, loaderClass=None)
    assert paths(cfg) == {
        "datacache": PG + "DataCache", "fetcher": "ABSENT", "reconciler": None, "indexLoader": None,
        "harvester": None, "recordcache": None, "mapper": P + "mapper.Mapper", "loader": None,
        "downloader": P + "downloader.BaseDownloader", "acquirer": None, "tester": None}
    cfg = add(cfgs, "results", "kept")
    assert cfg["recordcache"].path == PG + "InternalRecordCache"


@pytest.mark.parametrize("group", ["internal", "external"])
def test_a_source_must_keep_its_records(cfgs, group, caplog):
    with pytest.raises(ValueError, match="only a results record can have no recordcacheClass"):
        add(cfgs, group, "norecs", recordcacheClass=None)
    assert "Failed to build component for norecs" in caplog.text


def test_null_says_none_for_the_rest(cfgs):
    cfg = add(cfgs, "external", "bare", mapperClass=None, loaderClass=None, downloaderClass=None,
              acquirerClass=None)
    assert [cfg[k] for k in ("mapper", "loader", "downloader", "acquirer")] == [None] * 4
