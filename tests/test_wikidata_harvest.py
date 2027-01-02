"""`lux harvest --source wikidata`: the items the last build used, brought
up to date (lux_pipeline/sources/wikidata/harvester.py). Wikidata's query
service and API are stubs over one dict of items."""

import datetime
import json
import logging

import pytest

from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.process.network.sparql import SparqlClient
from lux_pipeline.process.tasks.harvest_task import HarvestManager
from lux_pipeline.process.network import wikidata as wikidata_api
from lux_pipeline.process.network.wikidata import WikidataApi, WikidataApiError
from lux_pipeline.sources.wikidata.fetcher import WdFetcher
from lux_pipeline.sources.wikidata.harvester import WikidataHarvester
from lux_pipeline.storage.cache.filesystem import FsCache

DUMP = "2026-12-10T08:00:00"
LATER = "2026-12-20T09:30:00"


def entity(ident, modified, label="new"):
    return {"id": ident, "type": "item", "modified": modified + "Z",
            "labels": {"en": {"language": "en", "value": label}},
            "descriptions": {}, "aliases": {}, "sitelinks": {}, "claims": {}}


class Wikidata:
    """What Wikidata has: ``{Q id: when modified}``, ``merged`` {Q id: the
    one it was merged into}, and the ids it never gave out."""

    def __init__(self):
        self.items, self.merged, self.unknown, self.asked = {}, {}, set(), []

    def rows(self, endpoint, query, path, names):
        assert "schema:dateModified" in query and names == ("item", "modified")
        for q, when in self.items.items():
            if f"wd:{q} " in query:
                yield (f"<http://www.wikidata.org/entity/{q}>",
                       f'"{when}Z"^^<http://www.w3.org/2001/XMLSchema#dateTime>')

    def ask(self, api, params):
        ids = params["ids"].split("|")
        assert len(ids) <= 50
        self.asked.append(ids)
        for q in ids:
            if q in self.unknown:
                raise WikidataApiError("no", {"code": "no-such-entity", "id": q})
        out = {}
        for q in ids:
            at = self.merged.get(q, q)
            out[q] = entity(at, self.items[at]) if at in self.items else {"id": q, "missing": ""}
        return {"entities": out}


@pytest.fixture
def live(monkeypatch):
    wd = Wikidata()
    monkeypatch.setattr(SparqlClient, "rows", lambda client, query, path, names:
                        wd.rows(client.endpoint, query, path, names))
    monkeypatch.setattr(WikidataApi, "ask", lambda api, params: wd.ask(api, params))
    return wd


class Configs:
    allow_network = False
    max_workers = 2
    log_dir = None
    ok_record_types = {"Person": "person", "Type": "concept", "Material": "concept"}
    internal, results = {}, {}

    def __init__(self, root):
        self.data_dir = self.temp_dir = str(root)
        self.external = {}

    def make_qua(self, ident, cls):
        return f"{ident}##qua{'Type' if cls == 'Material' else cls}"

    def split_qua(self, key):
        return key.split("##qua")


@pytest.fixture
def cfg(tmp_path):
    cfgs = Configs(tmp_path)
    cfg = {"name": "wikidata", "type": "external", "all_configs": cfgs,
           "namespace": "http://www.wikidata.org/entity/", "fetch": "https://x/{identifier}"}
    for name in ("datacache", "recordcache"):
        cfg[name] = FsCache({"name": f"wd_{name}", "base_dir": str(tmp_path), "tabletype": name,
                             "all_configs": cfgs})
    cfg["fetcher"] = WdFetcher(cfg)
    cfg["harvester"] = WikidataHarvester(cfg)
    cfgs.external["wikidata"] = cfg
    return cfg


def use(cfg, *idents, held=DUMP, cls="Type"):
    """`idents` used by the last build, their datacache rows as of `held`
    (None: no row)."""
    for q in idents:
        cfg["recordcache"].set({"id": q, "type": cls}, identifier=f"{q}##qua{cls}")
        if held:
            cfg["datacache"].set({"id": q, "prefLabel": {"en": "old"}}, identifier=q,
                                 record_time=held)


def harvest(cfg, until=None):
    """A harvest's changes, as the change log has them."""
    cfg["harvester"].prepare(0, 1, until=until)
    cfg["harvester"].process()
    log = ChangeLog(cfg["all_configs"])
    path = log.path("wikidata")
    try:
        with open(path) as fh:
            got = [json.loads(line) for line in fh]
    except FileNotFoundError:
        return []
    open(path, "w").close()
    return [(e["change"], e["identifier"], e["time"]) for e in got]


def label(cfg, ident):
    row = cfg["datacache"].get(ident)
    return row and row["data"]["prefLabel"]["en"]


def test_only_what_was_used_and_has_changed_is_fetched(cfg, live):
    use(cfg, "Q10", "Q9", "Q8")
    cfg["datacache"].set({"id": "Q7", "prefLabel": {"en": "old"}}, identifier="Q7",
                         record_time=DUMP)            # held, never used
    live.items = {"Q7": LATER, "Q8": DUMP, "Q9": LATER, "Q10": LATER}
    assert harvest(cfg) == [("update", "Q9", LATER), ("update", "Q10", LATER)]
    assert live.asked == [["Q9", "Q10"]]
    assert [label(cfg, q) for q in ("Q7", "Q8", "Q9", "Q10")] == ["old", "old", "new", "new"]
    # each row now says when its item was changed: nothing to do again
    assert cfg["datacache"].metadata("Q9", "record_time")["record_time"].isoformat() == LATER
    assert harvest(cfg) == [] and len(live.asked) == 1


def test_an_item_used_but_not_held_is_a_create(cfg, live):
    use(cfg, "Q1", held=None)
    live.items = {"Q1": DUMP}
    assert harvest(cfg) == [("create", "Q1", DUMP)]


def test_a_deleted_item_goes_with_the_record_made_of_it(cfg, live):
    use(cfg, "Q1", "Q2", "Q3")
    live.items, live.unknown = {"Q2": DUMP}, {"Q3"}
    assert [c[:2] for c in harvest(cfg)] == [("delete", "Q3"), ("delete", "Q1")]
    assert list(cfg["datacache"].iter_keys()) == ["Q2"]
    assert list(cfg["recordcache"].iter_keys()) == ["Q2##quaType"]


def test_a_merged_item_gives_way_to_the_one_it_was_merged_into(cfg, live):
    use(cfg, "Q1", "Q2")
    live.merged, live.items = {"Q1": "Q50", "Q2": "Q50"}, {"Q50": LATER}
    assert [c[:2] for c in harvest(cfg)] == [("delete", "Q1"), ("create", "Q50"), ("delete", "Q2")]
    assert cfg["datacache"].get("Q50")["data"]["id"] == "Q50"
    assert not cfg["datacache"].has_item("Q1")


def test_a_row_that_does_not_say_is_as_old_as_a_dump_may_be(cfg, live):
    loaded = "2026-12-15T05:50:59.153926"
    use(cfg, "Q1", "Q2", held=loaded)
    live.items = {"Q1": "2026-12-14T00:00:00", "Q2": "2026-10-01T00:00:00"}
    assert harvest(cfg) == [("update", "Q1", "2026-12-14T00:00:00")]


def test_until_says_what_they_are_as_of(cfg, live):
    use(cfg, "Q1", "Q2", held="2026-12-15T05:50:59.153926")
    use(cfg, "Q3")                                    # says for itself
    live.items = {"Q1": "2026-12-01T00:00:00", "Q2": "2026-12-14T00:00:00", "Q3": DUMP}
    assert harvest(cfg, until="2026-12-09T00:00:00") == [("update", "Q2", "2026-12-14T00:00:00")]


def test_no_build_nothing_to_do(cfg, live, caplog):
    live.items = {"Q1": LATER}
    with caplog.at_level(logging.WARNING, "lux_pipeline"):
        assert harvest(cfg) == []
    assert "no build has used an item" in caplog.text and not live.asked


def test_fetched_fifty_at_a_time_in_order(cfg, live):
    ids = [f"Q{n}" for n in range(1, 231)]
    live.items = dict.fromkeys(ids, LATER)
    cfg["fetcher"].enabled = True
    got = list(cfg["fetcher"].fetch_many(ids))
    assert [g[0] for g in got] == ids and [len(a) for a in live.asked].count(50) == 4
    assert got[0][1]["source"] == "wikidata" and got[0][2] == LATER + "Z"


def test_an_item_that_cannot_be_read_is_left_for_next_time(cfg, live, caplog):
    use(cfg, "Q1", "Q2")
    live.items = {"Q1": LATER, "Q2": LATER}
    read = cfg["fetcher"].post_process
    cfg["fetcher"].post_process = lambda js, q: read({} if q == "Q1" else js, q)
    assert [c[1] for c in harvest(cfg)] == ["Q2"]
    assert "could not read Q1" in caplog.text and label(cfg, "Q1") == "old"


@pytest.mark.parametrize("args, workers", [({}, 1), ({"two_phase": True}, 2)])
def test_the_manager_takes_it_in_one_worker(cfg, live, args, workers):
    from argparse import Namespace
    use(cfg, "Q1", "Q2")
    live.items = {"Q1": LATER, "Q2": LATER}
    m = HarvestManager(cfg["all_configs"], workers, Namespace(**args))
    m.maybe_add("external", cfg)
    assert m.sources == [("external", "wikidata")]
    m.phase = 2 if args else 0
    counts = [m._distributed(n, cfg["all_configs"], lambda **k: None) for n in range(workers)]
    assert [c["updates"] for c in counts] == [2, 0][:workers]
    assert not any(c["failed"] for c in counts)


# --- the API ------------------------------------------------------------------


class Answer:
    def __init__(self, js=None, status=200, headers=None):
        self.js, self.status_code, self.headers = js, status, headers or {}
        self.text = json.dumps(js)

    def json(self):
        return self.js


@pytest.fixture
def client(monkeypatch):
    waits = []
    monkeypatch.setattr(wikidata_api.time, "sleep", waits.append)
    monkeypatch.setattr(wikidata_api.time, "monotonic", lambda: 100.0)
    api = WikidataApi()
    api.waits, api.answers, api.params = waits, [], []

    def get(url, params, timeout, **kw):
        api.params.append(params)
        return api.answers.pop(0)
    monkeypatch.setattr(api.session, "get", get)
    return api


def test_it_says_who_to_contact_and_keeps_its_pace(client):
    assert "https://github.com/project-lux" in client.session.headers["User-Agent"]
    client.answers = [Answer({"ok": 1})] * 3
    for _ in range(3):
        client.ask({})
    assert client.waits == pytest.approx([1 / 3, 2 / 3])        # 180 a minute


def test_it_comes_back_when_told_to_and_gives_up_in_the_end(client):
    client.answers = [Answer(status=429, headers={"Retry-After": "40"}),
                      Answer({"error": {"code": "maxlag"}}), Answer({"ok": 1})]
    assert client.ask({}) == {"ok": 1}
    assert [w for w in client.waits if w > 5] == [40, 10]
    client.answers = [Answer(status=500)] * client.ATTEMPTS
    with pytest.raises(WikidataApiError, match="answered 500"):
        client.ask({})


def test_an_id_never_given_out_does_not_lose_the_others(client):
    client.answers = [Answer({"error": {"code": "no-such-entity", "id": "Q2"}}),
                      Answer({"entities": {"Q1": {"id": "Q1"}, "Q3": {"id": "Q3", "missing": ""}}})]
    assert client.entities(["Q1", "Q2", "Q3"]) == {"Q1": {"id": "Q1"}, "Q2": None, "Q3": None}
    assert client.params[1]["ids"] == "Q1|Q3"


def test_the_loader_stores_when_wikidata_changed_it(tmp_path, monkeypatch):
    import contextlib
    import gzip
    from lux_pipeline.sources.wikidata.loader import WdLoader
    dump = tmp_path / "dump.json.gz"
    with gzip.open(dump, "wt") as fh:
        bare = {k: v for k, v in entity("Q2", DUMP).items() if k != "modified"}
        fh.write("[\n" + json.dumps(entity("Q1", DUMP), separators=(",", ":")) + ",\n"
                 + json.dumps(bare, separators=(",", ":")) + "\n]\n")
    cache = FsCache({"name": "wd", "base_dir": str(tmp_path), "tabletype": "datacache"})
    loader = WdLoader.__new__(WdLoader)
    loader.config = {"name": "wikidata", "datacache": cache, "dumpFilePath": str(dump),
                     "dumpFileType": "arraylines.gz/json"}
    monkeypatch.setattr(WdLoader, "process_equivs", lambda self, rec: ([], []))
    monkeypatch.setattr(WdLoader, "index_row_writers",
                        lambda self, *a: contextlib.nullcontext())
    loader.prepare(0, 1)
    assert loader.process() == 2
    held = cache.metadata_multi(["Q1", "Q2", "Q3"], "record_time")
    assert held["Q1"] == datetime.datetime.fromisoformat(DUMP)
    assert set(held) == {"Q1", "Q2"} and held["Q2"] != held["Q1"]
