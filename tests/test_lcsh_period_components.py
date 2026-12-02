"""An LCSH heading's period component (a blank node such as "1789-1799")
points at the library's period record that `periods_by_name.json` names.

From 2025-07-15 to 2026-12 the ``yul:`` prefix in that file was expanded to
``https://linkedhttps://linked-art.library.yale.edu/node/<uuid>``, so the
component never referred to the library record."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from webui_fixtures import DIRS, make_configs

UUID = "bb39b46c-6a06-4bed-b0c8-a1e8cceb5ef4"
NODE = f"https://linked-art.library.yale.edu/node/{UUID}"
SH = "http://id.loc.gov/authorities/subjects/sh0000001"


def heading(period_label):
    return {"identifier": "sh0000001", "data": {"@graph": [{
        "@id": SH,
        "@type": ["madsrdf:ComplexSubject", "madsrdf:Authority"],
        "madsrdf:authoritativeLabel": {"@value": f"France--History--{period_label}"},
        "madsrdf:componentList": {"@list": [
            {"@id": "_:b1", "@type": ["madsrdf:Temporal"],
             "madsrdf:authoritativeLabel": {"@value": period_label}}]},
    }]}}


def mapper(tmp_path, periods):
    cfgs = make_configs(tmp_path, sources=("ycba", "aat", "lcsh", "lcnaf"))
    (tmp_path / DIRS["data_dir"] / "periods_by_name.json").write_text(json.dumps(periods))
    cfgs.get_idmap()
    cfgs.cache_globals()
    cfgs.instantiate_all()
    return cfgs.external["lcsh"]["mapper"]


def test_a_period_component_names_the_library_record(tmp_path):
    m = mapper(tmp_path, {"1789-1799": f"yul:{UUID}", "(1566)": "http://example.org/p/1"})
    assert m.period_uri("1789-1799") == NODE
    assert m.period_uri("(1566)") == "http://example.org/p/1"
    assert m.period_uri("unknown") == ""
    out = m.transform(heading("1789-1799"), "Type")
    [ref] = out["data"]["created_by"]["influenced_by"]
    assert ref["id"] == NODE and ref["type"] == "Period"


def test_an_unknown_period_adds_no_components(tmp_path):
    out = mapper(tmp_path, {}).transform(heading("1789-1799"), "Type")
    assert "created_by" not in out["data"]
