"""merge_common's alternate-name classification carries the label
"Alternate Name" (it said "Sort Name" beside the alternate-name id)."""

from lux_pipeline.process.merger import RecordMerger


class Configs:
    pass


def merger():
    m = object.__new__(RecordMerger)
    m.configs = Configs()
    m.globals = {"primaryName": "aat:primary", "alternateName": "aat:alternate",
                 "sortName": "aat:sort"}
    m.internal_sources = ["ycba"]
    return m


def test_an_alternate_name_is_labelled_alternate():
    rec = {"id": "https://lux.example/p", "type": "Person", "identified_by": [
        {"type": "Name", "content": "Jane Smith", "classified_as": [{"id": "aat:primary", "type": "Type"}]},
        {"type": "Name", "content": "J. Smith"}]}
    merge = {"type": "Person", "identified_by": [
        {"type": "Name", "content": "J. Smith", "classified_as": [{"id": "aat:alternate", "type": "Type"}]}]}
    merger().merge_common(rec, merge, "wikidata")
    added = rec["identified_by"][1]["classified_as"]
    assert [(c["id"], c["_label"]) for c in added] == [("aat:alternate", "Alternate Name")]
    assert added[0]["equivalent"][0]["id"] == "http://vocab.getty.edu/aat/300264273"
