"""merge_person hands merge_actor its arguments in order.

It called ``merge_actor(rec, merge, skip, msource)`` against the signature
``(rec, merge, msource, skip)``, so for a Person (merge_group was right):
`skip` was the source's name, and ``"carried_out" in skip`` a substring
test that never held, so a field merge_common had just copied over was
merged again with itself; and `msource` was the skip list. When the base
record had no ``carried_out``, its professional activity was then merged
into itself: merge_common deleted its ``type`` and raised KeyError, which
MergeHandler logs as "Failed to merge" -- the member's source never
reached the record's ``sources``.
"""

from lux_pipeline.process.merger import RecordMerger

PROFESSIONAL = "http://vocab.getty.edu/aat/300393177"


class Configs:
    pass


def merger():
    m = object.__new__(RecordMerger)
    m.configs = Configs()
    m.globals = {"primaryName": "aat:primary",
                 "alternateName": "aat:alternate",
                 "sortName": "aat:sort"}
    m.internal_sources = ["ycba"]
    return m


def person(**kw):
    base = {"id": "https://lux.example/p", "type": "Person"}
    base.update(kw)
    return base


def activity(note):
    return {"type": "Activity",
            "classified_as": [{"id": PROFESSIONAL, "type": "Type"}],
            "referred_to_by": [{"type": "LinguisticObject", "content": note}]}


def test_a_professional_activity_new_to_the_record_is_copied_whole():
    rec = person()
    merger().merge_common(rec, person(carried_out=[activity("b")]), "wikidata")
    assert rec["carried_out"] == [activity("b")]


def test_professional_activities_on_both_are_merged():
    rec = person(carried_out=[activity("a")])
    merger().merge_common(rec, person(carried_out=[activity("b")]), "wikidata")
    notes = [r["content"] for r in rec["carried_out"][0]["referred_to_by"]]
    assert notes == ["a", "b"]


def test_merge_actor_gets_the_source_and_the_skip_list(monkeypatch):
    seen = []
    m = merger()
    monkeypatch.setattr(m, "merge_actor", lambda rec, merge, msource, skip:
                        seen.append((msource, skip)))
    m.merge_common(person(), person(residence=[{"id": "r1", "type": "Place"}]), "wikidata")
    assert seen == [("wikidata", ["residence"])]


def test_a_whole_merge_records_the_members_source():
    """Through RecordMerger.merge, which is what MergeHandler calls."""
    m = merger()
    m.should_merge = lambda base, to_merge: True
    base = {"data": person(), "sources": ["ycba"]}
    to_merge = {"data": person(carried_out=[activity("b")]), "source": "wikidata"}
    m.merge(base, to_merge)
    assert base["sources"] == ["ycba", "wikidata"]
    assert base["data"]["carried_out"][0]["type"] == "Activity"
