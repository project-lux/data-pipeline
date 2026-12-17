"""The marklogic results keep no records: ``"recordcacheClass": null`` on
a results record builds it with no record cache, a source cannot do that,
and `lux show`'s marklogic stage is the merged record through the
MarkLogic mapper, made when asked (the export makes its documents the same
way and stores none)."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.records import journey, resolve
from webui_fixtures import FS, INTERNAL_URI, make_configs, make_installation, seed_records

MARKLOGIC = {"name": "marklogic", "type": "results", "namespace": INTERNAL_URI,
             "datacacheClass": FS + "DataCache", "recordcache2Class": FS + "RecordCache",
             "recordcacheClass": None,
             "mapperClass": "lux_pipeline.process.base.mapper.Mapper", "acquirerClass": None}


def with_marklogic(root, **changes):
    make_installation(root)
    rec = dict(MARKLOGIC, **changes)
    (Path(root) / "config_cache" / "marklogic.json").write_text(json.dumps(rec))
    return make_configs(root, instantiate=True)


class StubMlMapper:
    """The MarkLogic mapper's shape: a document around the record's data.
    Changes the data it is given, as MlMapper does (a Set's
    classification), so a caller has to hand it a copy."""

    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []

    def transform(self, record, rectype=None, reference=False):
        self.calls.append((record.get("yuid"), rectype))
        if self.fail:
            raise ValueError("cannot map")
        record["data"]["touched"] = True
        return {"json": record["data"], "triples": [], "admin": {"change": record.get("change")}}


def test_a_results_record_with_a_null_recordcache_class_has_no_record_cache(tmp_path):
    cfgs = with_marklogic(tmp_path / "inst")
    ml = cfgs.results["marklogic"]
    assert ml["recordcache"] is None
    assert ml["mapper"] is not None
    # the merged results are untouched
    assert cfgs.results["merged"]["recordcache"] is not None


def test_a_source_must_keep_its_record_cache(tmp_path):
    from lux_pipeline.config import Config
    root = tmp_path / "inst"
    make_installation(root)
    rec = json.loads((root / "config_cache" / "aat.json").read_text())
    rec["recordcacheClass"] = None
    (root / "config_cache" / "aat.json").write_text(json.dumps(rec))
    cfgs = Config(basepath=str(root))
    with pytest.raises(ValueError, match="only a results record can have no recordcacheClass"):
        cfgs.instantiate("aat", "external")


@pytest.fixture
def seeded(tmp_path):
    cfgs = with_marklogic(tmp_path / "inst")
    return cfgs, seed_records(cfgs)


def test_the_marklogic_stage_is_the_merged_record_mapped(seeded):
    cfgs, seeded = seeded
    mapper = StubMlMapper()
    cfgs.results["marklogic"]["mapper"] = mapper
    s = seeded["aat"]
    j = journey(cfgs, resolve(cfgs, s["uuid"]))
    merged = j["merged"]
    assert j["marklogic"]["key"] == s["uuid"]
    doc = j["marklogic"]["row"]["data"]
    assert doc["json"]["id"] == merged["row"]["data"]["id"]
    assert doc["json"]["touched"] is True
    assert mapper.calls == [(merged["row"].get("yuid"), merged["row"]["data"]["type"])]
    # mapped from a copy: the merged row shown beside it is as stored
    assert "touched" not in merged["row"]["data"]


def test_a_mapper_that_fails_is_a_note(seeded):
    cfgs, seeded = seeded
    cfgs.results["marklogic"]["mapper"] = StubMlMapper(fail=True)
    j = journey(cfgs, resolve(cfgs, seeded["aat"]["uuid"]))
    assert j["merged"] is not None
    assert j["marklogic"] is None
    assert "marklogic: ValueError: cannot map" in j["notes"]


def test_no_merged_record_no_marklogic_stage(seeded):
    cfgs, _ = seeded
    mapper = StubMlMapper()
    cfgs.results["marklogic"]["mapper"] = mapper
    j = journey(cfgs, resolve(cfgs, "0e59009d-ed65-45f8-be83-46be0984fd12"))
    assert j["merged"] is None and j["marklogic"] is None
    assert mapper.calls == []


def test_without_marklogic_results_there_is_no_stage(tmp_path):
    cfgs = make_configs(tmp_path / "inst", instantiate=True)
    s = seed_records(cfgs)["aat"]
    j = journey(cfgs, resolve(cfgs, s["uuid"]))
    assert j["merged"] is not None and j["marklogic"] is None
