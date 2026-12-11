"""`records.journey` and `lux show` list the entity judgments and the
record rules' table rows a record gets (docs/artifacts.md): looked up as
the mapper does with ``mapped=True``, else on the stored record."""

import json

import pytest

from lux_pipeline import records
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.cli.show import summary_lines
from lux_pipeline.artifacts.stores import entity_judgments, rule_tables
from webui_fixtures import make_configs, make_installation, seed_records

ULAN = "http://vocab.getty.edu/ulan/"
AAT = "http://vocab.getty.edu/aat/"
LCNAF = "http://id.loc.gov/authorities/names/"
FRANCE = LCNAF + "n79058874"
SOURCES = ("ycba", "aat", "ulan", "lcnaf")
PLACES = "parenthetical_places"

ARTIST, RENAMED, GONE = ULAN + "500000001", ULAN + "500000002", AAT + "300000009"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.setattr(entity_judgments, "_stores", {})
    monkeypatch.setattr(rule_tables, "_stores", {})


RECORDS = [
    {"name": "jm", "type": "artifact", "generatorClass": "artifact_fixtures.Judged",
     "files": ["jm.json"], "judgments": [[ARTIST, {"id": RENAMED}], [GONE, {"id": None}]]},
    {"name": "entity_judgments", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
     "files": ["entity_judgments.lmdb"], "artifacts": ["jm"]},
    {"name": "tm", "type": "artifact", "generatorClass": "artifact_fixtures.Tabled",
     "files": ["tm.json"], "rows": [[PLACES, "France", FRANCE]]},
    {"name": "rule_tables", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.stores.rule_tables.RuleTables",
     "files": ["rule_tables.lmdb"], "artifacts": ["tm"]},
    {"name": PLACES, "type": "rule", "ruleClass": "lux_pipeline.artifacts.rules.places.ParentheticalPlace",
     "table": PLACES, "sources": ["ycba"], "classes": ["HumanMadeObject"]},
]


class NoDiffs:
    def reconcile(self, uri, kind):
        return []


def installed(tmp_path, records_=RECORDS):
    """The W00 installation with the ycba record referring to ARTIST and
    with GONE as an equivalent, stored as the mapper left it (the
    judgments applied), and the stores made; returns (cfgs, ref)."""
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records_:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cache = make_configs(root, sources=SOURCES).artifacts_cache
    for rec in records_:
        if rec["type"] == "artifact":
            cache.make(rec["name"])
    cfgs = make_configs(root, instantiate=True, sources=SOURCES)
    seeded = seed_records(cfgs)["ycba"]
    raw = {"@context": "https://linked.art/ns/v1/linked-art.json", "id": seeded["uri"],
           "type": "HumanMadeObject", "_label": "Portrait of a Lady (France)",
           "produced_by": {"type": "Production",
                           "carried_out_by": [{"id": ARTIST, "type": "Person", "_label": "A"}]},
           "equivalent": [{"id": GONE, "type": "HumanMadeObject", "_label": "gone"}]}
    ycba = cfgs.internal["ycba"]
    ycba["datacache"][seeded["identifier"]] = raw
    stored = json.loads(json.dumps(raw))
    stored["produced_by"]["carried_out_by"][0]["id"] = RENAMED
    del stored["equivalent"]
    ycba["recordcache"][seeded["key"]] = stored
    return cfgs, records.resolve(cfgs, seeded["uri"])


def test_mapped_the_judgments_are_those_the_mapper_applies(tmp_path):
    cfgs, ref = installed(tmp_path)
    records.instantiate_source(cfgs, "ycba")
    # this installation has no merged reconciler: no different-from pairs
    cfgs.internal["ycba"]["mapper"].global_reconciler = NoDiffs()
    j = records.journey(cfgs, ref, mapped=True)
    assert [(e["uri"], e["applies"], e["judgment"].get("id")) for e in j["judgments"]] == [
        (GONE, "equivalent", None), (ARTIST, "reference", RENAMED)]
    assert j["rules"] == [{"rule": PLACES, "table": PLACES, "rows": {"France": FRANCE}}]
    assert not [n for n in j["notes"] if n.startswith("judgments, rules")]
    lines = summary_lines(j)
    assert "  judgments    2" in lines
    pad = " " * 17
    assert f"{pad}equivalent {GONE} removed (jm)" in lines
    assert f"{pad}reference {ARTIST} renamed {RENAMED} (jm)" in lines
    assert "  rules        1" in lines
    assert f"{pad}{PLACES} ({PLACES}): France -> {FRANCE}" in lines


def test_unmapped_they_are_looked_up_on_the_stored_record_and_it_says_so(tmp_path):
    cfgs, ref = installed(tmp_path)
    j = records.journey(cfgs, ref)
    # the stored record has the replacement, and no longer the equivalent
    assert j["judgments"] == []
    # the rule's key is in the label, which the rule does not change
    assert j["rules"] == [{"rule": PLACES, "table": PLACES, "rows": {"France": FRANCE}}]
    assert any(n.startswith("judgments, rules: looked up on the stored record")
               for n in j["notes"])
    assert "  judgments    -" in summary_lines(j)


def test_a_dropped_record_says_why(tmp_path):
    cfgs, ref = installed(tmp_path)
    own = ref.uri
    entry = {"uri": own, "applies": "record",
             "judgment": {"id": None, "origin": [{"artifact": "sheet", "row": 4}]}}
    assert entity_judgments.describe(entry) == "record dropped: judged to be nothing (sheet row 4)"
    entry["judgment"] = {"id": RENAMED, "type": "Person", "origin": []}
    assert entity_judgments.describe(entry) == (f"record dropped: replaced by {RENAMED}; class Person "
                                         f"(origin not recorded)")


def test_without_the_stores_there_is_nothing_to_list(tmp_path):
    cfgs, ref = installed(tmp_path, [])
    j = records.journey(cfgs, ref)
    assert j["judgments"] is None and j["rules"] is None
    assert not [n for n in j["notes"] if n.startswith("judgments, rules")]
    lines = summary_lines(j)
    assert not [line for line in lines if line.lstrip().startswith(("judgments", "rules"))]


def test_a_yuid_has_neither(tmp_path):
    cfgs, ref = installed(tmp_path)
    j = records.journey(cfgs, records.resolve(cfgs, ref.uri))
    yuid = j["identity"]["yuid"]
    j = records.journey(cfgs, records.resolve(cfgs, yuid))
    assert j["judgments"] is None and j["rules"] is None
