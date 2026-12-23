"""The table of record types (`config_schema.RECORDS`) and what `Config`
does with a record of each."""

import pytest

from lux_pipeline import config_schema as schema
from lux_pipeline.config import Config
from lux_pipeline.config_checks import CHECKS
from lux_pipeline.config_schema import DISABLEABLE, RECORD, RECORD_TYPES, RECORDS, SOURCE_TYPES, RecordType
from lux_pipeline.storage.cache.abstract import AbstractCache
from webui_fixtures import make_configs


def test_the_tables_names():
    assert RECORD_TYPES == ("base", "system", "caches", "default", "globals", "internal",
                            "external", "results", "map", "config", "artifact", "rule", "upload")
    assert SOURCE_TYPES == ("internal", "external", "results")
    assert DISABLEABLE == ("internal", "external", "results", "map", "config", "artifact", "rule",
                           "upload")
    assert [r.type for r in RECORDS if r.tables] == ["internal", "external", "results", "map"]
    assert [r.type for r in RECORDS if r.by_name] == ["map"]


def test_every_type_has_a_catalogue_and_every_check_a_type():
    assert set(schema.KEYS) == set(RECORD_TYPES) - {"default"}
    assert set(CHECKS) <= set(RECORD_TYPES)


def test_a_record_kind():
    assert [RecordType.kind_of(t) for t in SOURCE_TYPES] == ["source"] * 3
    assert RecordType.kind_of("artifact") == "artifact" and RecordType.kind_of("odd") == "odd"


def test_config_has_each_place_records_are_filed(tmp_path):
    cfgs = make_configs(tmp_path)
    for kind in RECORDS:
        if kind.filed:
            assert isinstance(getattr(cfgs, kind.filed), dict), kind.type


@pytest.mark.parametrize("typ, filed", [(r.type, r.filed) for r in RECORDS if r.filed])
def test_a_record_is_filed_forgotten_and_disabled_by_its_type(tmp_path, typ, filed):
    cfgs = make_configs(tmp_path)
    rec = {"type": typ, "name": "thing_one"}
    cfgs.handle_config_record("thing_one", rec, origin={"store": "s", "path": "/x/thing_one.json"})
    assert getattr(cfgs, filed)["thing_one"] is rec
    assert cfgs.record_origins["thing_one"]["store"] == "s"
    cfgs.handle_config_record("thing_one", {**rec, "disabled": True},
                              origin={"store": "s", "path": "/x/thing_one.json"})
    assert "thing_one" not in getattr(cfgs, filed)
    assert cfgs.disabled["thing_one"] == typ
    assert cfgs.record_origins["thing_one"]["disabled"] is True


def test_a_map_is_filed_by_its_name(tmp_path):
    cfgs = make_configs(tmp_path)
    cfgs.handle_config_record("some_key", {"type": "map", "name": "other_map"})
    assert "other_map" in cfgs.map_stores and "some_key" not in cfgs.map_stores
    cfgs.forget("some_key", {"type": "map", "name": "other_map"})
    assert "other_map" not in cfgs.map_stores


@pytest.mark.parametrize("typ", ["base", "system", "caches", "globals"])
def test_a_record_there_is_one_of_cannot_be_disabled(tmp_path, typ):
    cfgs = make_configs(tmp_path)
    with pytest.raises(ValueError, match="cannot be disabled \\(only internal, external, results, "
                                         "map, config, artifact, rule, upload\\)"):
        cfgs.handle_config_record("k", {"type": typ, "disabled": True})


def test_a_bad_table_name_stops_a_source_or_map_only(tmp_path):
    cfgs = make_configs(tmp_path)
    for typ in ("internal", "map"):
        with pytest.raises(ValueError, match="cannot name a Postgres table"):
            cfgs.handle_config_record(f"{typ}_key", {"type": typ, "name": "Bad-Name"})
    cfgs.handle_config_record("Bad-Name", {"type": "artifact", "name": "Bad-Name"})
    assert "Bad-Name" in cfgs.artifacts


def test_an_unknown_type_is_filed_nowhere(tmp_path, caplog):
    cfgs = make_configs(tmp_path)
    with caplog.at_level("CRITICAL", logger="lux_pipeline"):
        cfgs.handle_config_record("k", {"type": "odd"})
    assert "Unknown config type: odd in k" in caplog.text


def test_a_records_origin_is_its_file_or_none(tmp_path):
    cfgs = make_configs(tmp_path)
    key = next(k for k, o in cfgs.record_origins.items() if o.get("path"))
    path = cfgs.record_origins[key]["path"]
    assert path.startswith("/") and path.endswith(".json")

    class NoFiles(AbstractCache):
        def __init__(self):
            pass

    assert Config.record_origin(NoFiles(), "k", "store") == {"store": "store", "path": None}
