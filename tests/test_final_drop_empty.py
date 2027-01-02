"""Cleaner.drop_empty (#247, #170): the final mapper's rules remove entries
and used to leave the emptied list behind ("classified_as": []); the merged
record now has no key with an empty list or dict."""

import copy
from types import SimpleNamespace

import pytest

from lux_pipeline.sources.lux.final.mapper import Cleaner

LUX = "https://lux.collections.yale.edu/data/"
G = {k: f"{LUX}concept/{k}" for k in (
    "primaryName", "sortName", "displayName", "alternateName", "alternateTitle",
    "translatedTitle", "officialName", "lang_en", "lang_es", "lang_fr", "lang_de",
    "lang_nl", "lang_zh")}


def test_empty_lists_and_dicts_go_at_every_depth():
    rec = {"a": [], "b": {}, "c": "", "d": 0, "e": False, "f": None,
           "g": [{"x": []}, {"y": 1, "z": {}}, [], {}, "s", 0],
           "h": {"i": {"j": []}}, "k": [3, 1, 2]}
    object.__new__(Cleaner).drop_empty(rec)
    assert rec == {"c": "", "d": 0, "e": False, "f": None, "g": [{"y": 1}, "s", 0],
                   "k": [3, 1, 2]}


def test_a_record_with_nothing_empty_is_untouched():
    rec = {"id": "x", "identified_by": [{"content": "A", "classified_as": [{"id": "t"}]}],
           "part_of": [{"id": "p"}], "born": {"timespan": {"begin_of_the_begin": "1900"}}}
    before = copy.deepcopy(rec)
    object.__new__(Cleaner).drop_empty(rec)
    assert rec == before


class Idmap:
    """A parent's cluster: an internal member only."""

    def __getitem__(self, key):
        return [f"{LUX}internal/1##quaPlace"]


def cleaner():
    m = object.__new__(Cleaner)
    m.globals = G
    # no internal source configured (a rule that reads the sources' records
    # finds none)
    m.configs = SimpleNamespace(internal={})
    m.idmap = Idmap()
    m.llm_person_names = None
    m.process_images = lambda data: None
    m.check_for_metatypes = lambda data: None
    m.apply_record_fixes = lambda rec: rec
    return m


def name(content, *cxns, lang=None):
    nm = {"type": "Name", "content": content,
          "classified_as": [{"id": G[c], "type": "Type"} for c in cxns]}
    if lang:
        nm["language"] = [{"id": G[lang], "type": "Language"}]
    return nm


def transformed(data):
    return cleaner().transform({"data": data}, data["type"])["data"]


def test_a_losing_sort_name_has_no_classified_as():
    data = {"id": f"{LUX}concept/x", "type": "Type", "identified_by": [
        name("Chair", "primaryName", lang="lang_en"),
        name("chair", "sortName", lang="lang_en"),
        name("chairs", "sortName", lang="lang_en")]}
    names = {n["content"]: n for n in transformed(data)["identified_by"]}
    assert [c["id"] for c in names["chair"]["classified_as"]] == [G["sortName"]]
    assert "classified_as" not in names["chairs"]


def test_a_place_whose_only_parent_goes_has_no_part_of():
    data = {"id": f"{LUX}place/x", "type": "Place",
            "identified_by": [name("Hamden", "primaryName")],
            "part_of": [{"id": f"{LUX}place/p", "type": "Place"}]}
    assert "part_of" not in transformed(data)


def test_a_record_that_is_its_own_broader_has_no_broader():
    data = {"id": f"{LUX}concept/x", "type": "Type",
            "identified_by": [name("Chair", "primaryName")],
            "broader": [{"id": f"{LUX}concept/x", "type": "Type"}]}
    assert "broader" not in transformed(data)
