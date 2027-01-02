"""The Getty mappers' shared `do_common` and the three `transform`s: the
English preferred name is the label, empty coordinates keep the Place,
AAT's `broader` follows the class, and a record with no name maps to
nothing in all three."""

import copy
from types import SimpleNamespace

import pytest

from lux_pipeline.sources.getty.mapper import AatMapper, TgnMapper, UlanMapper

PREF = {"id": "http://vocab.getty.edu/term/type/Descriptor", "type": "Type"}


def mapper(cls, name):
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    return cls({"all_configs": cfgs, "namespace": f"http://vocab.getty.edu/{name}/", "name": name})


def name(content, lang, pref=True):
    js = {"type": "Name", "content": content, "language": [{"_label": lang}]}
    if pref:
        js["classified_as"] = [PREF]
    return js


def row(name_, data):
    data = dict(data)
    data.setdefault("id", f"http://vocab.getty.edu/{name_}/1")
    data.setdefault("_label", "a term (thing)")
    return {"identifier": "1", "data": data, "source": name_}


def mapped(cls, name_, data, rectype):
    out = mapper(cls, name_).transform(row(name_, data), rectype)
    return out and out["data"]


# --- the label ----------------------------------------------------------------


def test_the_english_preferred_name_is_the_label():
    data = {"type": "Type", "identified_by": [name("chaise", "fr"), name("chair", "en")]}
    rec = mapped(AatMapper, "aat", data, "Type")
    assert rec["_label"] == "chair"
    assert [n["content"] for n in rec["identified_by"]] == ["chaise", "chair"]


def test_with_no_english_name_the_first_is_the_label():
    data = {"type": "Type", "identified_by": [name("chaise", "fr"), name("Stuhl", "de")]}
    assert mapped(AatMapper, "aat", data, "Type")["_label"] == "chaise"


def test_an_english_name_that_is_not_preferred_is_not_the_label():
    data = {"type": "Person",
            "identified_by": [name("Rembrandt van Rijn", "nl"), name("Rembrandt", "en", pref=False)]}
    assert mapped(UlanMapper, "ulan", data, "Person")["_label"] == "Rembrandt van Rijn"


# --- coordinates --------------------------------------------------------------


def place(coords):
    return {"type": "Place", "identified_by": [
        name("Oxford", "en"), {"type": "crm:E47_Spatial_Coordinates", "value": coords}]}


def test_empty_coordinates_keep_the_place():
    rec = mapped(TgnMapper, "tgn", place("  "), "Place")
    assert rec["_label"] == "Oxford"
    assert "defined_by" not in rec


def test_coordinates_are_a_point():
    rec = mapped(TgnMapper, "tgn", place("[-1.5,52.0]"), "Place")
    assert rec["defined_by"] == "POINT ( -1.5 52.0 )"


# --- AAT's broader ------------------------------------------------------------

BROADER = "http://vocab.getty.edu/aat/300037680"


def term():
    return {"type": "Type", "identified_by": [name("chair", "en")],
            "part_of": [{"id": BROADER, "_label": "seating furniture"}]}


@pytest.mark.parametrize("rectype", [None, "Type"])
def test_broader_does_not_depend_on_the_rectype(rectype):
    rec = mapped(AatMapper, "aat", term(), rectype)
    assert rec["type"] == "Type"
    assert rec["broader"] == [{"id": BROADER, "type": "Type", "_label": "seating furniture"}]


# --- no name, no record -------------------------------------------------------


@pytest.mark.parametrize("cls,name_,data,rectype", [
    (UlanMapper, "ulan", {"type": "Person"}, "Person"),
    (UlanMapper, "ulan", {"type": "Person", "identified_by": [
        {"type": "Identifier", "content": "500011051"}]}, "Person"),
    (TgnMapper, "tgn", {"type": "Place", "identified_by": [
        {"type": "Identifier", "content": "7011931"}]}, "Place"),
    (AatMapper, "aat", {"type": "Type"}, "Type"),
])
def test_a_record_with_no_name_maps_to_nothing(cls, name_, data, rectype):
    assert mapped(cls, name_, data, rectype) is None


@pytest.mark.parametrize("cls,name_,rectype", [
    (UlanMapper, "ulan", "Person"), (TgnMapper, "tgn", "Place")])
def test_a_record_with_a_name_maps(cls, name_, rectype):
    rec = mapped(cls, name_, {"type": rectype, "identified_by": [name("Oxford", "en")]}, rectype)
    assert rec["_label"] == "Oxford"


# --- BUG49: a statement's language is the first short code, as a name's -------

def _lang_of(part):
    lang = getattr(part, "language", None)
    return lang[0]._label if isinstance(lang, list) and lang else getattr(lang, "_label", lang)


def statement(lang):
    return {"type": "LinguisticObject", "content": "A note.", "language": [{"_label": lang}]}


@pytest.mark.parametrize("label", [["fr", "en"], ["fre", "eng"], ["French", "fr", "en"]])
def test_a_statement_and_a_name_take_the_same_short_code(label):
    m = mapper(AatMapper, "aat")
    st = m.process_getty_statement(statement(label))
    nm = m.process_getty_name(name("Chose", label, pref=False))
    assert _lang_of(st) == _lang_of(nm) == _lang_of(m.process_getty_statement(statement("fr")))


def test_a_statement_with_a_string_label_is_as_before():
    m = mapper(AatMapper, "aat")
    assert _lang_of(m.process_getty_statement(statement("en"))) == \
        _lang_of(m.process_getty_name(name("Thing", "en", pref=False)))


# --- BUG50: transform leaves its row's part_of alone --------------------------


def tgn_place():
    return {"type": "Place", "identified_by": [name("Oxford", "en")],
            "part_of": [{"id": "http://vocab.getty.edu/tgn/7002445", "_label": "England"}],
            "broader": [{"id": "http://vocab.getty.edu/tgn/7008591", "_label": "Oxfordshire"}]}


def aat_term():
    t = term()
    t["broader"] = [{"id": "http://vocab.getty.edu/aat/300037681", "_label": "furniture"}]
    return t


@pytest.mark.parametrize("cls,name_,data,rectype", [
    (AatMapper, "aat", aat_term(), "Type"),
    (TgnMapper, "tgn", tgn_place(), "Place"),
])
def test_transform_leaves_the_row_as_it_was_and_maps_the_same_twice(cls, name_, data, rectype):
    m = mapper(cls, name_)
    r = row(name_, data)
    before = copy.deepcopy(r)
    first = m.transform(r, rectype)["data"]
    assert r == before
    second = m.transform(r, rectype)["data"]
    assert first == second
