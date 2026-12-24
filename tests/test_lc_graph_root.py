"""LcMapper.graph_root: an LC record's @graph as a tree under the node the
record is about. The mapper's transform and LCIndexLoader.acquire_record
each had their own copy of it."""

import copy

from lux_pipeline.sources.lc.index_loader import LCIndexLoader
from lux_pipeline.sources.lc.mapper import LcMapper

NS = "http://id.loc.gov/authorities/names/"


def mapper():
    m = object.__new__(LcMapper)
    m.namespace = NS
    m.ignore_types = ["madsrdf:DeprecatedAuthority", "madsrdf:NameTitle"]
    m.acquirer = object()
    return m


def record(types=("madsrdf:PersonalName", "madsrdf:Authority"), top=None):
    top = top or {"@id": "/authorities/names/n1"}
    return {"identifier": "n1", "data": {**top, "@graph": [
        {"@id": NS + "n1", "@type": list(types), "madsrdf:authoritativeLabel": "Name, A",
         "madsrdf:identifiesRWO": {"@id": "http://id.loc.gov/rwo/agents/n1"},
         "madsrdf:hasVariant": [{"@id": "_:b1"}, {"@id": "_:b2"}]},
        {"@id": "http://id.loc.gov/rwo/agents/n1", "madsrdf:birthDate": "1850"},
        {"@id": "_:b1", "madsrdf:variantLabel": "A. Name"},
        {"@id": "_:b2", "madsrdf:variantLabel": "Name"},
        {"no id": True},
    ]}}


def test_the_tree_under_the_records_own_node():
    ident, root = mapper().graph_root(record())
    assert ident == "n1"
    assert root["@id"] == NS + "n1"
    assert root["madsrdf:identifiesRWO"]["madsrdf:birthDate"] == "1850"
    assert [v["madsrdf:variantLabel"] for v in root["madsrdf:hasVariant"]] == ["A. Name", "Name"]


def test_a_record_named_by_its_context_or_its_identifier():
    by_context = record(top={"@context": {"about": NS + "n1"}})
    assert mapper().graph_root(by_context)[0] == "n1"
    by_identifier = record(top={"@context": "http://example.org/context"})
    assert mapper().graph_root(by_identifier)[0] == "n1"


def test_a_graph_wrapped_as_value():
    rec = record()
    rec["data"] = {"value": rec["data"]["@graph"]}
    ident, root = mapper().graph_root(rec)
    assert (ident, root["@id"]) == ("n1", NS + "n1")


def test_none_without_the_node_or_for_an_ignored_type():
    missing = record()
    missing["data"]["@graph"] = missing["data"]["@graph"][1:]
    assert mapper().graph_root(missing) is None
    assert mapper().graph_root(record(types=["madsrdf:DeprecatedAuthority"])) is None
    assert mapper().transform(record(types=["madsrdf:NameTitle"])) is None


def test_transform_returns_the_tree_and_drops_a_title_unless_asked_for_one():
    rec = record()
    assert mapper().transform(copy.deepcopy(rec)) == mapper().graph_root(copy.deepcopy(rec))[1]
    title = record(types=["madsrdf:Title", "madsrdf:Authority"])
    assert mapper().transform(copy.deepcopy(title)) is None
    assert mapper().transform(copy.deepcopy(title), "LinguisticObject")["@id"] == NS + "n1"


def test_the_index_loader_reads_the_record_as_the_mapper_does():
    loader = object.__new__(LCIndexLoader)
    loader.mapper = mapper()
    rec = record()
    assert loader.acquire_record(copy.deepcopy(rec)) == {
        "identifier": "n1", "data": mapper().graph_root(copy.deepcopy(rec))[1]}
    assert loader.acquire_record(record(types=["madsrdf:DeprecatedAuthority"])) is None
    # a title is indexed: only the mapper drops it
    title = record(types=["madsrdf:Title"])
    assert loader.acquire_record(title)["identifier"] == "n1"
