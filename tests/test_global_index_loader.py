"""GlobalIndexLoader: the merged same-as / different-from indexes, loaded
from the CSVs in sameAs/ and differentFrom/, in a real LMDB.

Before 2026-12-02 a pair was stored as the CSV wrote it, though the
GlobalReconciler looks a record's ids up in their canonical form (so
``https://www.wikidata.org/entity/Q1`` never matched), and each load
replaced a key's value, so a URI in two files kept only the pairs of the
file loaded last."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.base.index_loader import TabLmdb
from lux_pipeline.sources.lux.final.index_loader import GlobalIndexLoader

NODE = "https://linked-art.library.yale.edu/node/n1"
NODE2 = "https://linked-art.library.yale.edu/node/n2"
WD = "http://www.wikidata.org/entity/Q1"
WD2 = "http://www.wikidata.org/entity/Q2"


class Cfgs:
    def canonicalize(self, uri):
        if "unknown.example" in uri:
            return None
        return uri.replace("https://www.wikidata.org/", "http://www.wikidata.org/")


def loader(tmp_path):
    return GlobalIndexLoader({
        "name": "merged", "all_configs": Cfgs(),
        "indexes": {"reconcile_id": {"path": str(tmp_path / "equivs.lmdb")},
                    "differents": {"path": str(tmp_path / "diffs.lmdb")}}})


def read(tmp_path, name="equivs.lmdb"):
    idx = TabLmdb.open(str(tmp_path / name), "r", readahead=False)
    try:
        return {k: sorted([v] if isinstance(v, str) else v) for k, v in idx.items()}
    finally:
        idx.close()


def csv(tmp_path, name, rows):
    p = tmp_path / name
    p.write_text("".join(",".join(r) + "\n" for r in rows))
    return str(p)


def test_pairs_are_stored_canonical_both_ways(tmp_path):
    f = csv(tmp_path, "a.csv", [[NODE, "https://www.wikidata.org/entity/Q1"]])
    assert loader(tmp_path).load(f, "equivs") == 2
    assert read(tmp_path) == {NODE: [WD], WD: [NODE]}


def test_a_uri_in_two_files_keeps_the_pairs_of_both(tmp_path):
    ld = loader(tmp_path)
    ld.load(csv(tmp_path, "a.csv", [[NODE, WD]]), "equivs")
    ld.load(csv(tmp_path, "b.csv", [[NODE, WD2], [NODE2, WD]]), "equivs")
    assert read(tmp_path) == {NODE: [WD, WD2], NODE2: [WD], WD: [NODE, NODE2], WD2: [NODE]}
    # loading a file again adds nothing
    ld.load(str(tmp_path / "a.csv"), "equivs")
    assert read(tmp_path)[NODE] == [WD, WD2]


def test_diffs_go_to_the_differents_index(tmp_path):
    loader(tmp_path).load(csv(tmp_path, "d.csv", [[WD, WD2]]), "diffs")
    assert read(tmp_path, "diffs.lmdb") == {WD: [WD2], WD2: [WD]}


def test_rows_skipped(tmp_path):
    f = csv(tmp_path, "a.csv", [["header", "row"], [NODE], [NODE, "http://unknown.example/x"],
                                [WD, "https://www.wikidata.org/entity/Q1"], [NODE, WD]])
    assert loader(tmp_path).load(f, "equivs") == 2
    assert read(tmp_path) == {NODE: [WD], WD: [NODE]}


def test_a_lux_uri_is_refused(tmp_path):
    f = csv(tmp_path, "a.csv", [[NODE, "https://lux.collections.yale.edu/data/person/x"]])
    with pytest.raises(ValueError, match="LUX URI"):
        loader(tmp_path).load(f, "equivs")
