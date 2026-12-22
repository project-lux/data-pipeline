"""`RecordGraph`: a merged record's reference graph as N-Triples, the
data an incremental update loads into QLever. No database: only the
configuration's settings."""

import logging
from types import SimpleNamespace

from lux_pipeline.process.reference_manager import (INTERNAL, LUX_DATA, MEMBER, RECORD_TYPE, REFS,
                                                     TRUE, RecordGraph)
from lux_pipeline.process.utils.ntriples import literal

LUX = "https://lux.collections.yale.edu/data/"
NS = "https://lux.collections.yale.edu/ns/"
YCBA = "https://ycba.example/data/"
YPM = "https://ypm.example/"
AAT = "http://vocab.getty.edu/aat/"
ME = f"{LUX}person/1"


def triples(data, namespaces=(), data_prefix=None):
    cfgs = SimpleNamespace(internal={ns: {"namespace": ns} for ns in namespaces})
    if data_prefix:
        cfgs.internal_uri = data_prefix
    return RecordGraph(cfgs).triples(data)


def rec(**kw):
    return {"id": ME, "type": "Person", **kw}


def test_the_predicates_are_in_the_lux_namespace():
    assert (RECORD_TYPE, REFS, MEMBER, INTERNAL) == (
        f"<{NS}recordType>", f"<{NS}refs>", f"<{NS}member>", f"<{NS}internal>")
    assert TRUE == '"true"^^<http://www.w3.org/2001/XMLSchema#boolean>'
    assert LUX_DATA == LUX


def test_a_bare_record_is_its_type():
    assert triples(rec()) == ([f'<{ME}> <{NS}recordType> "Person" .'], 0)


def test_references_anywhere_below_the_top_each_once_never_itself():
    data = rec(
        _label="someone",
        classified_as=[{"id": f"{LUX}concept/1", "type": "Type",
                        "classified_as": [{"id": f"{LUX}concept/2", "type": "Type"}]}],
        born={"type": "Birth", "took_place_at": [{"id": f"{LUX}place/1", "type": "Place"}],
              "timespan": {"type": "TimeSpan"}},
        member_of=[{"id": f"{LUX}concept/1", "type": "Set"}, {"id": ME, "type": "Person"}],
        referred_to_by=[{"type": "LinguisticObject", "content": "text",
                         "classified_as": [{"id": f"{AAT}300435416", "type": "Type"}]}])
    lines, skipped = triples(data)
    assert lines == [f'<{ME}> <{NS}recordType> "Person" .',
                     f"<{ME}> <{NS}refs> <{LUX}concept/1> .",
                     f"<{ME}> <{NS}refs> <{LUX}concept/2> .",
                     f"<{ME}> <{NS}refs> <{LUX}place/1> ."]
    assert skipped == 0


def test_skip_props_are_not_followed():
    data = rec(
        equivalent=[{"id": f"{YCBA}p/1", "type": "Person",
                     "classified_as": [{"id": f"{LUX}concept/9", "type": "Type"}]}],
        access_point=[{"id": f"{LUX}digital/1", "type": "DigitalObject"}],
        conforms_to=[{"id": f"{LUX}concept/8", "type": "Type"}],
        subject_of=[{"type": "LinguisticObject",
                     "digitally_carried_by": [{"type": "DigitalObject",
                                               "access_point": [{"id": f"{LUX}x/1"}]}]}])
    lines, _ = triples(data)
    assert not [l for l in lines if f"<{NS}refs>" in l]


def test_members_each_once_and_internal_when_one_is():
    data = rec(equivalent=[{"id": f"{AAT}500"}, {"id": f"{YCBA}p/1"}, {"id": f"{AAT}500"}])
    lines, _ = triples(data, namespaces=[YCBA, YPM])
    assert lines == [f'<{ME}> <{NS}recordType> "Person" .',
                     f"<{ME}> <{NS}member> <{AAT}500> .",
                     f"<{ME}> <{NS}member> <{YCBA}p/1> .",
                     f"<{ME}> <{NS}internal> {TRUE} ."]


def test_no_internal_member_no_internal_triple():
    data = rec(equivalent=[{"id": f"{AAT}500"}])
    lines, _ = triples(data, namespaces=(YCBA,))
    assert not [l for l in lines if f"<{NS}internal>" in l]
    # and none without any namespaces at all
    assert not [l for l in triples(rec(equivalent=[{"id": f"{YCBA}p/1"}]))[0]
                if f"<{NS}internal>" in l]


def test_another_data_prefix():
    other = "https://lux-test.example/data/"
    data = {"id": f"{other}a", "type": "Set",
            "member_of": [{"id": f"{other}b"}, {"id": f"{LUX}c"}]}
    lines, _ = triples(data, data_prefix=other)
    assert [l for l in lines if f"<{NS}refs>" in l] == [f"<{other}a> <{NS}refs> <{other}b> ."]


def test_unusable_iris_are_left_out_and_counted(caplog):
    data = rec(member_of=[{"id": f"{LUX}set/with space"}],
               equivalent=[{"id": "no scheme here"}, {"id": f"{AAT}1"}, {"id": 5}])
    with caplog.at_level(logging.DEBUG, logger="lux_pipeline"):
        lines, skipped = triples(data)
    # a space is percent-encoded by clean_iri; text with no scheme cannot be an IRI
    assert lines == [f'<{ME}> <{NS}recordType> "Person" .',
                     f"<{ME}> <{NS}refs> <{LUX}set/with%20space> .",
                     f"<{ME}> <{NS}member> <{AAT}1> ."]
    assert skipped == 1
    assert caplog.text.count("not usable") == 1


def test_a_record_whose_own_id_is_unusable_gives_nothing():
    assert triples({"id": "nope", "type": "Person"}) == ([], 1)
    assert triples({"type": "Person"}) == ([], 1)


def test_literals_are_escaped():
    assert literal('a"b\\c\nd\re') == '"a\\"b\\\\c\\nd\\re"'
    lines, _ = triples({"id": ME, "type": 'Odd"Type\n'})
    assert lines == [f'<{ME}> <{NS}recordType> "Odd\\"Type\\n" .']


def test_no_type_no_type_triple():
    data = {"id": ME, "member_of": [{"id": f"{LUX}set/1"}]}
    assert triples(data) == ([f"<{ME}> <{NS}refs> <{LUX}set/1> ."], 0)
