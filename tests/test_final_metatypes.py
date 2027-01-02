"""The merged record's metatypes (lux/final/mapper.py `check_for_metatypes`,
#246): a metatype the idmap has no YUID for is written with its own URI as
the id, never ``"id": null``, and is reported once per worker."""

import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.sources.lux.final.mapper import Cleaner

AAT = "http://vocab.getty.edu/aat/300250435"
SRC = "http://vocab.getty.edu/aat/300033618"


class Qua:
    """The three `Config` helpers `check_for_metatypes` uses."""

    def is_qua(self, recid):
        return "##qua" in recid

    def make_qua(self, recid, typ):
        return recid if "##qua" in recid else f"{recid}##qua{typ}"

    def split_qua(self, recid):
        return recid.split("##qua")


class Idmap:
    def __init__(self, answers):
        self.answers = answers
        self.asked = []

    def __getitem__(self, key):
        self.asked.append(key)
        return self.answers.get(key)


def cleaner(answers):
    m = object.__new__(Cleaner)
    m.configs = Qua()
    m.metatypes = {SRC: [AAT]}
    m.metatype_yuid_cache = {}
    m.idmap = Idmap(answers)
    return m


def record():
    return {"id": "https://lux.collections.yale.edu/data/concept/x",
            "equivalent": [{"id": SRC, "type": "Type"}]}


def unidentified(caplog):
    return [r for r in caplog.records
            if getattr(r, "lux_event", {}).get("failure") == "metatype_unidentified"]


def test_a_metatype_with_no_yuid_takes_its_own_uri(caplog):
    m = cleaner({})
    caplog.set_level(logging.WARNING, logger="lux_pipeline.maps")
    recs = [record(), record()]
    for rec in recs:
        m.check_for_metatypes(rec)
    for rec in recs:
        assert rec["classified_as"] == [{"id": AAT, "type": "Type", "_label": "Metatype"}]
    events = unidentified(caplog)
    assert len(events) == 1
    assert events[0].lux_event["value"] == f"{AAT}##quaType"
    # asked once per worker, not once per record
    assert m.idmap.asked == [f"{AAT}##quaType"]


def test_the_uri_is_not_added_twice():
    m = cleaner({})
    rec = record()
    rec["classified_as"] = [{"id": AAT, "type": "Type"}]
    m.check_for_metatypes(rec)
    assert rec["classified_as"] == [{"id": AAT, "type": "Type"}]


def test_a_metatype_with_a_yuid_is_as_before(caplog):
    yuid = "https://lux.collections.yale.edu/data/concept/mt"
    m = cleaner({f"{AAT}##quaType": yuid})
    caplog.set_level(logging.WARNING, logger="lux_pipeline.maps")
    rec = record()
    m.check_for_metatypes(rec)
    m.check_for_metatypes(rec)
    assert rec["classified_as"] == [{
        "id": yuid, "type": "Type", "_label": "Metatype",
        "equivalent": [{"id": AAT, "type": "Type", "_label": "Metatype"}]}]
    assert unidentified(caplog) == []
    assert m.idmap.asked == [f"{AAT}##quaType"]
