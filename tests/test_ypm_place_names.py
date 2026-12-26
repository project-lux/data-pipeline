"""YpmMapper on a Place's names: a classified Name with no content is
dropped before the "[no locality data]" check reads the names (it was a
KeyError, and the place was lost)."""

from lux_pipeline.sources.yale.ypm.mapper import YpmMapper

PRIMARY = {"id": "http://vocab.getty.edu/aat/300404670", "type": "Type"}
ALTERNATE = {"id": "http://vocab.getty.edu/aat/300264273", "type": "Type"}


def mapped(names):
    m = YpmMapper.__new__(YpmMapper)
    rec = {"identifier": "p1", "data": {"id": "https://ypm.example/place/p1", "type": "Place",
                                        "identified_by": names}}
    return m.transform(rec, "Place")["data"]["identified_by"]


def test_a_classified_name_with_no_content_is_dropped():
    names = [{"type": "Name", "classified_as": [ALTERNATE]},
             {"type": "Name", "content": "New Haven", "classified_as": [PRIMARY]}]
    assert mapped(names) == [{"type": "Name", "content": "New Haven", "classified_as": [PRIMARY]}]


def test_no_locality_data_takes_the_alternate_name():
    names = [{"type": "Name", "content": "[No Locality Data]", "classified_as": [PRIMARY]},
             {"type": "Name", "content": "Hamden", "classified_as": [ALTERNATE]}]
    assert mapped(names) == [{"type": "Name", "content": "Hamden", "classified_as": [PRIMARY]}]
