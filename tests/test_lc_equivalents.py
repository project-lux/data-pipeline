"""Which external URIs an LC record is the same as (lc/equivalents.py).

``sawwd`` was never set, so the close-match loop ran on every record and
added every close match but BnF's: GND, VIAF, ISNI and the rest became
equivalents, which the reconciler follows from record to record. SKOS
closeMatch is not sameAs (build 2026-12-07's crawl); only a single
Wikidata close match, on a record with no Wikidata exact match, is kept.
The mapper and the index loader had a copy each and now share one.
"""

from lux_pipeline.sources.lc.equivalents import external_equivalents
from lux_pipeline.sources.lc.index_loader import LCIndexLoader

WD1 = "http://www.wikidata.org/entity/Q1"
WD2 = "http://www.wikidata.org/entity/Q2"
GND = "https://d-nb.info/gnd/118540238"
VIAF = "http://viaf.org/viaf/24602065"
ISNI = "http://isni.org/isni/0000000121203689"
BNF = "http://data.bnf.fr/ark:/12148/cb11904052q"


def test_close_matches_other_than_wikidata_are_never_equivalents():
    assert external_equivalents([], [VIAF], [GND, ISNI, BNF]) == [VIAF]


def test_one_wikidata_close_match_is_kept_without_a_wikidata_exact_match():
    assert external_equivalents([], [VIAF], [GND, {"@id": WD1}]) == [VIAF, WD1]


def test_no_wikidata_close_match_when_an_exact_match_is_wikidata():
    assert external_equivalents([], [WD1], [WD2]) == [WD1]


def test_two_wikidata_close_matches_are_different_items_and_neither_is_kept():
    assert external_equivalents([], [VIAF], [WD1, WD2, WD1]) == [VIAF]


def test_exact_matches_are_as_before():
    rwo = ["http://dbpedia.org/resource/X", "http://id.loc.gov/rwo/agents/n79021164",
           "http://vocab.getty.edu/tgn/7000874-place", VIAF]
    exact = [{"@id": "http://viaf.org/viaf/99"}, GND, GND]
    # dbpedia and LC's rwo dropped, TGN's -place mended, the second VIAF
    # and the repeated GND left out
    assert external_equivalents(rwo, exact, []) == [
        "http://vocab.getty.edu/tgn/7000874", VIAF, GND]
    # single values rather than lists, and nothing at all
    assert external_equivalents({"@id": VIAF}, GND, WD1) == [VIAF, GND, WD1]
    assert external_equivalents([], [], []) == []


def test_the_index_loader_reads_the_same_uris():
    rec = {"madsrdf:identifiesRWO": [],
           "madsrdf:hasExactExternalAuthority": [{"@id": VIAF}],
           "madsrdf:hasCloseExternalAuthority": [{"@id": GND}, {"@id": WD1}]}
    loader = object.__new__(LCIndexLoader)
    assert loader.extract_uris(rec) == [VIAF, WD1]
