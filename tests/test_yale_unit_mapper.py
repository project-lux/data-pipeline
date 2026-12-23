"""UnitMapper: what the Yale units' mappers (yuag, ypm, ycba, the library)
each did with their own copy of the same loop."""

from types import SimpleNamespace

from lux_pipeline.sources.yale.library.mapper import YulMapper
from lux_pipeline.sources.yale.unit_mapper import UnitMapper
from lux_pipeline.sources.yale.ypm.mapper import YpmMapper

AAT = "http://vocab.getty.edu/aat/"
ACCESSION = AAT + "300312355"
ITEM = {"id": AAT + "300404024", "type": "Type", "_label": "Collection Item"}


def bare(cls=UnitMapper):
    # the methods tested read nothing a mapper's __init__ sets up
    return cls.__new__(cls)


def identifier(cxn, content="1999.1", typ="Identifier"):
    return {"type": typ, "content": content, "classified_as": [{"id": cxn, "type": "Type"}]}


def test_drop_without_changes_the_list_in_place():
    items = [{"id": "a"}, {"_label": "no id"}, {"id": "b"}, {"_label": "no id"}]
    same = items
    UnitMapper.drop_without(items, "id")
    assert same == [{"id": "a"}, {"id": "b"}]


def test_an_accession_number_makes_a_collection_item():
    data = {"type": "HumanMadeObject", "identified_by": [identifier(AAT + "1"), identifier(ACCESSION)]}
    assert bare().mark_collection_item(data) is True
    assert data["classified_as"] == [ITEM]


def test_the_classification_is_added_to_those_there():
    other = {"id": AAT + "300033618", "type": "Type"}
    data = {"type": "HumanMadeObject", "classified_as": [other], "identified_by": [identifier(ACCESSION)]}
    bare().mark_collection_item(data)
    assert data["classified_as"] == [other, ITEM]


def test_no_accession_number_no_classification():
    for data in (
        {"type": "Person"},
        {"type": "Person", "identified_by": [{"type": "Name", "content": "x"}]},
        {"type": "Person", "identified_by": [identifier(AAT + "1")]},
        # a Name classified as an accession number is not an Identifier
        {"type": "Person", "identified_by": [identifier(ACCESSION, typ="Name")]},
        {"type": "Person", "identified_by": [{"type": "Identifier", "content": "1"}]},
    ):
        assert bare().mark_collection_item(data) is False
        assert "classified_as" not in data


def test_ypm_counts_its_own_number_types():
    for aat in ("300404620", "300404621", "300312355"):
        assert bare(YpmMapper).is_collection_item({"identified_by": [identifier(AAT + aat)]})
    assert not bare(UnitMapper).is_collection_item({"identified_by": [identifier(AAT + "300404620")]})


def test_the_library_tells_by_class_or_ils_identifier():
    yul = bare(YulMapper)
    system = AAT + "300435704"
    assert yul.is_collection_item({"type": "HumanMadeObject"})
    assert yul.is_collection_item({"type": "DigitalObject"})
    assert yul.is_collection_item({"type": "LinguisticObject", "identified_by": [identifier(system, "ils:yul:123")]})
    for ident in (
        identifier(system, "ils:yul:mfhd:123"),      # a holdings record
        identifier(system, "other:123"),
        identifier(ACCESSION, "ils:yul:123"),
        {"type": "Identifier", "classified_as": [{"id": system}]},          # no content
        {"type": "Identifier", "content": "ils:yul:1", "classified_as": [{"_label": "no id"}]},
    ):
        assert not yul.is_collection_item({"type": "LinguisticObject", "identified_by": [ident]})
