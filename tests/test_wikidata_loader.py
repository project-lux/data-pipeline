"""WdLoader on the loader DSL: the entity dump (``arraylines.gz/json``),
properties dropped, each item's time of change stored with it, and the
identifier index's rows written as the dump is read."""

import gzip
import os
from types import SimpleNamespace

from lux_pipeline.artifacts.indexes import load_rows
from lux_pipeline.process.base.loader import Loader
from lux_pipeline.sources.wikidata.loader import WdLoader
from cache_doubles import DictCache


class Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)

    @property
    def total(self):
        return [c["total"] for c in self.calls if "total" in c]

    @property
    def advanced(self):
        return sum(c.get("advance", 0) for c in self.calls)


class Cache(DictCache):
    def __init__(self):
        super().__init__()
        self.times = {}

    def set(self, value, identifier=None, record_time=None):
        self[identifier] = value
        self.times[identifier] = record_time

    def checkpoint(self):
        pass

    def commit(self):
        pass


def entity(qid, modified="2026-10-01T12:00:00Z", viaf=None, typ="item"):
    claims = {}
    if viaf:
        claims["P214"] = [{"mainsnak": {"snaktype": "value",
                                        "datavalue": {"type": "string", "value": viaf}},
                           "rank": "normal"}]
    js = {"type": typ, "id": qid, "labels": {"en": {"language": "en", "value": f"label {qid}"}},
          "descriptions": {}, "aliases": {}, "claims": claims, "sitelinks": {}}
    if modified:
        js["modified"] = modified
    return js


def dump_of(tmp_path, entities, closing="]\n"):
    import ujson as json
    dump = tmp_path / "latest-all.json.gz"
    with gzip.open(dump, "wt") as fh:
        fh.write("[\n" + ",\n".join(json.dumps(e) for e in entities) + "\n" + closing)
    return dump


def loader(tmp_path, dump, my_slice=0, max_slice=1, **extra):
    cfgs = SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path),
                           artifacts_cache=SimpleNamespace(lmdb_directory=str(tmp_path / "idx")))
    ldr = WdLoader.__new__(WdLoader)
    ldr.config = {"name": "wikidata", "all_configs": cfgs, "datacache": Cache(),
                  "dumpFilePath": str(dump), "dumpFileType": "arraylines.gz/json",
                  "indexes": {"reconcile_id": {}}, **extra}
    # the real one reads the source's property table (WdConfigManager)
    ldr.process_equivs = lambda rec: ([(f"viaf:{v}", rec["data"]["id"]) for v in rec["data"].get("P214", [])], [])
    ldr.prepare(my_slice, max_slice, progress=Recorder())
    ldr.rows_run = {"run": "load-test", "prefix": None, "started": "2026-12-23T00:00:00+00:00"}
    return ldr, cfgs


def rows_of(cfgs):
    found = load_rows(cfgs, "wikidata", "reconcile_id").latest()
    return sorted((k.decode(), r.decode()) for name in os.listdir(found.directory) if name.endswith(".run")
                  for k, r, _t in found.runs.read(os.path.join(found.directory, name)))


def test_items_are_stored_as_the_fetcher_stores_them_and_properties_dropped(tmp_path):
    dump = dump_of(tmp_path, [entity("Q1", viaf="111"), entity("P214", typ="property"), entity("Q2")])
    ldr, cfgs = loader(tmp_path, dump)
    assert ldr.process() == 2
    assert ldr.out_cache == {
        "Q1": {"id": "Q1", "prefLabel": {"en": "label Q1"}, "altLabel": {}, "description": {},
               "P214": ["111"]},
        "Q2": {"id": "Q2", "prefLabel": {"en": "label Q2"}, "altLabel": {}, "description": {}}}
    assert rows_of(cfgs) == [("viaf:111", "Q1")]


def test_the_time_wikidata_changed_an_item_is_stored_with_it(tmp_path):
    dump = dump_of(tmp_path, [entity("Q1", "2026-10-01T12:00:00Z"), entity("Q2", modified=None),
                              entity("Q3", "2026-11-05T08:30:00Z")])
    ldr, _ = loader(tmp_path, dump)
    ldr.process()
    # without the Z; an item that does not say is not given the one before's
    assert ldr.out_cache.times == {"Q1": "2026-10-01T12:00:00", "Q3": "2026-11-05T08:30:00"}
    assert set(ldr.out_cache) == {"Q1", "Q2", "Q3"}


def test_each_slice_takes_its_lines_and_its_share_of_the_bar(tmp_path):
    dump = dump_of(tmp_path, [entity("Q1", viaf="1"), entity("P1", typ="property"), entity("Q2", viaf="2"),
                              entity("Q3", viaf="3"), entity("Q4", viaf="4")])
    seen, rows = [], []
    for n in range(2):
        ldr, cfgs = loader(tmp_path, dump, n, 2, totalRecords=100)
        ldr.process()
        seen.append(sorted(ldr.out_cache))
        assert ldr.progress.total == [50] and ldr.progress.advanced == len(ldr.out_cache)
    # the DSL counts lines from one: the second and fourth are slice 0's,
    # and the second is the property
    assert seen == [["Q3"], ["Q1", "Q2", "Q4"]]
    assert rows_of(cfgs) == [("viaf:1", "Q1"), ("viaf:2", "Q2"), ("viaf:3", "Q3"), ("viaf:4", "Q4")]


def test_the_lines_opening_and_closing_the_array_are_not_records(tmp_path):
    # "[" and "]" on lines of their own, and a blank line after
    dump = dump_of(tmp_path, [entity("Q1"), entity("Q2")], closing="]\n\n")
    seen = []
    for n in range(2):
        ldr, _ = loader(tmp_path, dump, n, 2)
        ldr.process()
        seen.append(sorted(ldr.out_cache))
    assert seen == [["Q2"], ["Q1"]]


def test_an_item_that_cannot_be_read_fails_the_load(tmp_path):
    import pytest
    broken = entity("Q2")
    del broken["labels"]
    dump = dump_of(tmp_path, [entity("Q1"), broken])
    ldr, _ = loader(tmp_path, dump)
    with pytest.raises(RuntimeError, match="1 file\\(s\\) failed to load"):
        ldr.process()
    assert sorted(ldr.out_cache) == ["Q1"]


def test_it_has_no_load_of_its_own():
    assert not hasattr(WdLoader, "load")
