"""An LCSH heading's period components (blank nodes such as "1789-1799")
(``madsrdf:Temporal``; other blank nodes are left out) get the library's
period records by label: the `PeriodComponents` rule
(lux_pipeline/rules/periods.py) and its table ``periods_by_name``, copied
in from ``periods_by_name.json`` (`artifacts.copied.TableFile`). A period
the table does not know is left out on its own, with the rule or without
it, and the heading keeps its other components (until 2026-12 one unknown
period dropped them all). On the W00 installation; no database, no
network.

From 2025-07-15 to 2026-12 the ``yul:`` prefix in that file was expanded to
``https://linkedhttps://linked-art.library.yale.edu/node/<uuid>``, so the
component never referred to the library record."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.process.utils import rules as rule_utils
from lux_pipeline.rules.periods import PeriodComponents, drop_unresolved, placeholders
from webui_fixtures import make_configs, make_installation

UUID = "bb39b46c-6a06-4bed-b0c8-a1e8cceb5ef4"
NODE = f"https://linked-art.library.yale.edu/node/{UUID}"
SH = "http://id.loc.gov/authorities/subjects/"
SOURCES = ("ycba", "aat", "lcsh", "lcnaf", "ils")
TABLE = "periods_by_name"
AAT = "http://vocab.getty.edu/aat/300020539"

RULE = {"name": "lcsh_period_components", "type": "rule",
        "ruleClass": "lux_pipeline.rules.periods.PeriodComponents",
        "table": TABLE, "sources": ["lcsh"]}
FILE = {"name": TABLE, "type": "artifact",
        "generatorClass": "lux_pipeline.artifacts.copied.TableFile",
        "files": ["periods_by_name.json"], "tables": {"periods_by_name.json": TABLE}}
STORE = {"name": "rule_tables", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.stores.RuleTables",
         "files": ["rule_tables.lmdb"], "artifacts": [TABLE]}


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.delenv(artifact_cache.WARNINGS_ENV, raising=False)
    monkeypatch.setattr(rule_utils, "_stores", {})


def heading(*labels, subject=None, blanks=()):
    """A heading with period components `labels`, a component with a URI
    (`subject`) and other blank components `blanks`: (madsrdf type, label)."""
    comps = [{"@id": f"_:b{n}", "@type": ["madsrdf:Temporal"],
              "madsrdf:authoritativeLabel": {"@value": lbl}} for n, lbl in enumerate(labels)]
    comps += [{"@id": f"_:o{n}", "@type": ["madsrdf:Authority", typ],
               "madsrdf:authoritativeLabel": {"@value": lbl}} for n, (typ, lbl) in enumerate(blanks)]
    if subject:
        comps.insert(0, {"@id": SH + subject, "@type": "madsrdf:Geographic"})
    return {"identifier": "sh0000001", "data": {"@graph": [{
        "@id": SH + "sh0000001",
        "@type": ["madsrdf:ComplexSubject", "madsrdf:Authority"],
        "madsrdf:authoritativeLabel": {"@value": "France--History--" + "--".join(labels)},
        "madsrdf:componentList": {"@list": comps},
    }]}}


def lcsh(tmp_path, periods, records=(RULE, FILE, STORE)):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cfgs = make_configs(root, sources=SOURCES)
    Path(cfgs.data_dir, "periods_by_name.json").write_text(json.dumps(periods))
    cache = cfgs.artifacts_cache
    if "rule_tables" in cfgs.artifacts:
        for name in cache.make_order([TABLE]):
            cache.make(name)
    return make_configs(root, instantiate=True, sources=SOURCES).external["lcsh"]


def mapped(src, rec):
    out = src["mapper"].transform(rec, "Type")
    return src["acquirer"].do_post_map(out, "Type", False)["data"]


def test_a_period_component_names_the_library_record(tmp_path):
    src = lcsh(tmp_path, {"1789-1799": f"yul:{UUID}", "early imperial china": AAT})
    [ref] = mapped(src, heading("1789-1799"))["created_by"]["influenced_by"]
    assert ref == {"id": NODE, "type": "Period", "_label": "1789-1799"}
    # by label, stripped and lower-cased; a URI as it is
    [ref] = mapped(src, heading(" Early Imperial China"))["created_by"]["influenced_by"]
    assert ref["id"] == AAT


def test_an_unknown_period_is_left_out_on_its_own(tmp_path):
    src = lcsh(tmp_path, {"1789-1799": f"yul:{UUID}"})
    data = mapped(src, heading("1789-1799", subject="sh85051369"))
    assert [r["id"] for r in data["created_by"]["influenced_by"]] == [SH + "sh85051369", NODE]
    data = mapped(src, heading("1789-1799", "1800-1899", subject="sh85051369"))
    assert [r["id"] for r in data["created_by"]["influenced_by"]] == [SH + "sh85051369", NODE]
    data = mapped(src, heading("1800-1899", subject="sh85051369"))
    assert [r["id"] for r in data["created_by"]["influenced_by"]] == [SH + "sh85051369"]
    # nothing left: no created_by
    assert "created_by" not in mapped(src, heading("1800-1899"))


def test_only_temporal_blank_nodes_are_periods(tmp_path):
    """LC writes topic, place, genre and name subdivisions as blank nodes
    too. They are not periods: left out, so the heading keeps its other
    components (each was a Period placeholder no table knew, which dropped
    every component of the heading)."""
    src = lcsh(tmp_path, {"1789-1799": f"yul:{UUID}"})
    blanks = [("madsrdf:Topic", "Group instruction"), ("madsrdf:Geographic", "Stockholm"),
              ("madsrdf:GenreForm", "Patterns"), ("madsrdf:PersonalName", "Elijah (Biblical prophet)")]
    data = mapped(src, heading("1789-1799", subject="sh85051369", blanks=blanks))
    assert [r["id"] for r in data["created_by"]["influenced_by"]] == [SH + "sh85051369", NODE]
    # a type given as a string, not a list
    rec = heading(subject="sh85051369", blanks=[("madsrdf:Topic", "Records")])
    rec["data"]["@graph"][0]["madsrdf:componentList"]["@list"][1]["@type"] = "madsrdf:Topic"
    [ref] = mapped(src, rec)["created_by"]["influenced_by"]
    assert ref["id"] == SH + "sh85051369"
    # nothing left: no empty created_by
    assert "created_by" not in mapped(src, heading(blanks=[("madsrdf:Topic", "Thermodynamics")]))
    # an unknown period is left out too
    data = mapped(src, heading("1800-1899", subject="sh85051369", blanks=blanks))
    assert [r["id"] for r in data["created_by"]["influenced_by"]] == [SH + "sh85051369"]


def test_without_the_rule_no_placeholder_leaves_the_mapper(tmp_path):
    src = lcsh(tmp_path, {"1789-1799": f"yul:{UUID}"}, records=())
    assert "created_by" not in mapped(src, heading("1789-1799"))
    [ref] = mapped(src, heading("1789-1799", subject="sh85051369"))["created_by"]["influenced_by"]
    assert ref["id"] == SH + "sh85051369"
    # and the old file is read by nothing
    assert not hasattr(src["mapper"], "period_names")
    pkg = Path(__file__).parent.parent / "lux_pipeline" / "sources"
    assert not [p for p in pkg.rglob("*.py") if "periods_by_name.json" in p.read_text()]


def test_the_rule_fills_and_drops():
    rule = PeriodComponents(RULE, None)
    data = {"created_by": {"type": "Creation", "influenced_by": [
        {"id": SH + "sh1", "type": "Type"}, {"type": "Period", "_label": "1789-1799 "}]}}
    assert rule.keys(data) == ["1789-1799"]
    assert rule.apply(data, {"1789-1799": NODE}) == "1 periods"
    assert data["created_by"]["influenced_by"][1]["id"] == NODE and not placeholders(data)
    data["created_by"]["influenced_by"].append({"type": "Period", "_label": "Later"})
    assert rule.apply(data, {"1789-1799": NODE}) == "1 unknown left out"
    assert [r["id"] for r in data["created_by"]["influenced_by"]] == [SH + "sh1", NODE]
    assert drop_unresolved(data) == 0
    data = {"created_by": {"type": "Creation", "influenced_by": [
        {"type": "Period", "_label": "1789-1799"}, {"type": "Period", "_label": "Later"}]}}
    assert rule.apply(data, {"1789-1799": NODE}) == "1 periods, 1 unknown left out"
    data["created_by"]["influenced_by"] = [{"type": "Period", "_label": "Later"}]
    assert rule.apply(data, {}) == "1 unknown left out"
    assert "created_by" not in data


def test_table_rows_expand_yul_and_lower_case_the_label():
    class Cfgs:
        def canonicalize(self, uri):
            return uri if uri.startswith(("https://linked-art", "http://vocab")) else None
    assert PeriodComponents.table_row(" (1566) ", f"yul:{UUID}", Cfgs()) == ("(1566)", NODE)
    assert PeriodComponents.table_row("Holocaust", AAT, Cfgs()) == ("holocaust", AAT)
    with pytest.raises(ValueError, match="cannot be made canonical"):
        PeriodComponents.table_row("x", "http://elsewhere.org/1", Cfgs())
