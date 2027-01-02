"""The table of a source's reconciliation indexes (`config_schema.INDEXES`)
and the artifact record derived from an ``indexes`` entry."""

from lux_pipeline.config_schema import INDEX, INDEXES, Index
from lux_pipeline.process.base.reconciler import INDEX_KINDS

SOURCE = {"name": "aat", "type": "external", "namespace": "http://vocab.getty.edu/aat/",
          "mapperClass": "m.M", "reconcilerClass": "r.R",
          "indexes": {"reconcile_id": {"maxAgeDays": 60}, "reconcile_label": {}}}


def test_the_table_is_the_two_indexes_in_order():
    assert [i.name for i in INDEXES] == ["reconcile_label", "reconcile_id"]
    assert [i.label for i in INDEXES] == ["name", "id"]
    assert list(INDEX) == ["reconcile_label", "reconcile_id"]
    assert INDEX_KINDS == (("name", "reconcile_label"), ("id", "reconcile_id"))


def test_an_index_is_named_for_its_source():
    assert INDEX["reconcile_id"].artifact_name("aat") == "aat.reconcile_id"


def test_an_index_not_in_the_table_is_its_own_label():
    assert Index.of("reconcile_id") is INDEX["reconcile_id"]
    other = Index.of("other")
    assert (other.label, other.artifact_name("aat")) == ("other", "aat.other")
    assert "other" not in INDEX


def test_entries_are_the_tables_names_in_its_order():
    assert Index.entries(SOURCE) == {"reconcile_label": {}, "reconcile_id": {"maxAgeDays": 60}}
    assert list(Index.entries(SOURCE)) == ["reconcile_label", "reconcile_id"]


def test_entries_leave_out_what_is_off_or_unknown():
    cfg = {"indexes": {"reconcile_label": None, "reconcile_id": False, "other": {}}}
    assert Index.entries(cfg) == {}
    assert Index.entries({"indexes": {"reconcile_id": True}}) == {"reconcile_id": {}}
    assert Index.entries({"indexes": ["reconcile_id"]}) == {}
    assert Index.entries({}) == {}


def test_entries_are_copies():
    got = Index.entries(SOURCE)
    got["reconcile_id"]["maxAgeDays"] = 1
    assert SOURCE["indexes"]["reconcile_id"] == {"maxAgeDays": 60}


def test_the_record_of_an_entry():
    assert INDEX["reconcile_id"].record(SOURCE, {"maxAgeDays": 60}) == {
        "type": "artifact", "name": "aat.reconcile_id", "derived_from": "aat",
        "index": "reconcile_id", "generatorClass": "lux_pipeline.artifacts.indexes.SourceIndex",
        "files": ["aat.reconcile_id.lmdb"], "sources": ["aat"], "mapExponent": 30,
        "maxAgeDays": 60,
        "basis": {"index": {"maxAgeDays": 60}, "indexLoaderClass": None, "reconcilerClass": "r.R",
                  "mapperClass": "m.M", "namespace": "http://vocab.getty.edu/aat/"}}


def test_the_records_defaults_and_map_size():
    rec = INDEX["reconcile_label"].record(SOURCE, {})
    assert rec["maxAgeDays"] == 90
    assert "errorAgeDays" not in rec and "maxShrink" not in rec
    assert INDEX["reconcile_label"].record({**SOURCE, "mapSizeExponent": 34}, {})["mapExponent"] == 34
    entry = {"mapExponent": 36, "errorAgeDays": 365, "maxShrink": 0.1, "maxAgeDays": None}
    rec = INDEX["reconcile_label"].record({**SOURCE, "mapSizeExponent": 34}, entry)
    assert (rec["mapExponent"], rec["errorAgeDays"], rec["maxShrink"]) == (36, 365, 0.1)
    assert "maxAgeDays" not in rec
    assert "maxGrowth" not in rec
    assert INDEX["reconcile_label"].record(SOURCE, {"maxGrowth": 0.3})["maxGrowth"] == 0.3
