"""Tests for the harvester protocol / driver split (refactor item 16)."""

import io
import json
import logging
import os
from types import SimpleNamespace

import pytest

import lux_pipeline.process.base.harvester as harvester_mod
from lux_pipeline.process.network import http as network_http
from lux_pipeline.process.base.harvester import (
    ASHarvester,
    ASProtocol,
    Harvester,
    HarvestProtocol,
    PmhHarvester,
    PmhProtocol,
)
from lux_pipeline.process.utils.io import count_lines
from lux_pipeline.sources.getty.harvester import GettyHarvester, GettyProtocol


# --- stubs ------------------------------------------------------------------


class FakeSession:
    """Serves canned bodies by URI and remembers what was asked for."""

    def __init__(self, pages):
        self.pages = pages
        self.requested = []
        self.headers = {}

    def get(self, uri, **kw):
        self.requested.append(uri)
        body = self.pages[uri]
        return SimpleNamespace(text=body if isinstance(body, str) else json.dumps(body),
                               status_code=200, headers={"content-type": "application/json"})


class Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)

    def advanced(self):
        return sum(c.get("advance", 0) for c in self.calls)

    def descriptions(self):
        return [c["description"] for c in self.calls if c.get("description")]

    def last_total(self):
        totals = [c["total"] for c in self.calls if c.get("total") is not None]
        return totals[-1] if totals else None


class DictCache(dict):
    """The slice of the datacache API the harvester touches."""

    def __init__(self, *a, latest="2000-01-01T00:00:00", **kw):
        super().__init__(*a, **kw)
        self._latest = latest
        self.sets = []
        self.insert_times = {}

    def __setitem__(self, key, value):
        # a real cache serialises, so the stored copy is independent
        super().__setitem__(key, {"data": json.loads(json.dumps(value))})

    def __getitem__(self, key):
        return super().get(key)

    def set(self, data, identifier=None, record_time=None):
        self.sets.append((identifier, record_time))
        self[identifier] = data

    def metadata(self, key, field="insert_time"):
        if key in self.insert_times:
            return {field: self.insert_times[key]}
        return None

    def latest(self):
        return self._latest


NS = "http://example.org/data/"
COLL = "https://example.org/stream/collection"
P1 = "https://example.org/stream/page/1"
P2 = "https://example.org/stream/page/2"
T1, T2, T3, T4 = ("2024-12-01T00:00:00", "2025-01-02T00:00:00", "2025-01-03T00:00:00", "2025-01-04T00:00:00")


def item(typ, when, ident):
    return {"type": typ, "endTime": when, "object": {"id": f"https://example.org/data/{ident}"}}


def record(ident):
    return {"id": f"{NS}{ident}", "type": "Person", "_label": ident}


def fetched(data, ident, source="src"):
    """What a `Fetcher` (the default one too) returns for a record."""
    return {"data": data, "source": source, "identifier": ident}


def as_pages():
    return {
        COLL: {"id": COLL, "first": {"id": P1}, "last": {"id": P2}},
        P2: {"id": P2, "prev": {"id": P1}, "orderedItems": [item("Update", T2, "a"), item("Delete", T3, "b"), item("Create", T4, "c")]},
        P1: {"id": P1, "orderedItems": [item("Update", T1, "d")]},
        f"{NS}a": record("a"),
        f"{NS}c": record("c"),
        f"{NS}d": record("d"),
    }


def no_idmap():
    raise AssertionError("harvesting opened the idmap")


def make_configs(tmp_path=None, **extra):
    cfgs = SimpleNamespace(
        internal={}, external={}, results={},
        data_dir=str(tmp_path) if tmp_path else "", temp_dir=str(tmp_path) if tmp_path else "",
        make_qua=lambda uri, typ: f"{uri}##qua{typ}",
        ok_record_types={"Person": "person", "HumanMadeObject": "object"},
        get_idmap=no_idmap,
    )
    for k, v in extra.items():
        setattr(cfgs, k, v)
    return cfgs


def make_config(configs=None, **keys):
    cfg = {"name": "src", "namespace": NS, "type": "internal", "activitystreams": [COLL],
           "all_configs": configs or make_configs()}
    cfg.update(keys)
    return cfg


def change_log(tmp_path, source="src"):
    """The entries a harvest logged for `source`."""
    path = tmp_path / "changes" / f"{source}.jsonl"
    if not path.exists():
        return []
    return [json.loads(l) for l in path.read_text().splitlines()]


def make_as(pages=None, progress=None, **keys):
    proto = ASProtocol(make_config(**keys))
    proto.session = FakeSession(pages if pages is not None else as_pages())
    if progress is not None:
        proto.progress = progress
    return proto


# --- ASProtocol -------------------------------------------------------------


def test_as_walks_pages_newest_first_and_yields_tuples():
    proto = make_as()
    got = list(proto.crawl())
    # no fetch template: the default fetcher gets <namespace><identifier>
    assert got == [
        ("create", "c", fetched(record("c"), "c"), T4),
        ("delete", "b", {}, ""),
        ("update", "a", fetched(record("a"), "a"), T2),
        ("update", "d", fetched(record("d"), "d"), T1),
    ]
    # collection, last page, items, then the prev page
    assert proto.session.requested[:2] == [COLL, P2]
    assert P1 in proto.session.requested
    assert proto.session.requested.index(P1) > proto.session.requested.index(f"{NS}a")


def test_as_last_harvest_stops_the_walk():
    proto = make_as()
    got = list(proto.crawl(last_harvest="2025-01-01T00:00:00"))
    assert [g[1] for g in got] == ["c", "b", "a"]
    assert f"{NS}d" not in proto.session.requested
    assert proto.page is None


def test_as_last_harvest_from_config():
    proto = make_as(last_harvest=T3)
    assert [g[1] for g in proto.crawl()] == ["c", "b"]


def test_as_refsonly_fetches_no_records():
    proto = make_as()
    got = list(proto.crawl(refsonly=True))
    assert got == [("create", "c", {}, T4), ("delete", "b", {}, T3), ("update", "a", {}, T2), ("update", "d", {}, T1)]
    assert not [u for u in proto.session.requested if u.startswith(NS)]


def test_as_dedupes_and_delete_shadows_older_changes():
    pages = as_pages()
    pages[P1]["orderedItems"] = [item("Update", T1, "b"), item("Update", T1, "c"), item("Update", T1, "d")]
    proto = make_as(pages)
    got = [(g[0], g[1]) for g in proto.crawl()]
    assert got == [("create", "c"), ("delete", "b"), ("update", "a"), ("update", "d")]


def test_as_unknown_type_is_update_and_https_is_smushed_to_namespace():
    pages = as_pages()
    pages[P2]["orderedItems"] = [{"type": "Frobnicate", "endTime": T2, "object": {"id": "https://example.org/data/a"}}]
    pages[P1]["orderedItems"] = []
    proto = make_as(pages)
    assert list(proto.crawl()) == [("update", "a", fetched(record("a"), "a"), T2)]
    assert f"{NS}a" in proto.session.requested


def test_as_harvest_from_skips_newer_changes():
    proto = make_as(harvest_from=T2)
    assert [g[1] for g in proto.crawl()] == ["a", "d"]


def test_as_refresh_marker_stops(caplog):
    pages = as_pages()
    pages[P2]["orderedItems"].insert(0, {"type": "Refresh", "endTime": T1, "object": {"id": f"{NS}x"}})
    proto = make_as(pages)
    # reversed: c, b, a, then the refresh marker stops the walk before page 1
    assert [g[1] for g in proto.crawl()] == ["c", "b", "a"]
    assert P1 not in proto.session.requested


def test_as_skips_newer_cached_record_and_empty_fetch(caplog):
    pages = as_pages()
    del pages[f"{NS}c"]  # the fetch fails
    cache = DictCache()
    cache.insert_times["a"] = SimpleNamespace(isoformat=lambda: "2026-01-01T00:00:00")
    proto = make_as(pages, datacache=cache)
    got = [g[1] for g in proto.crawl()]
    assert got == ["b", "d"]
    assert f"{NS}a" not in proto.session.requested
    assert "got None from c" in caplog.text


def test_as_uses_fetcher_when_configured():
    class Fetcher:
        enabled = False

        def fetch(self, ident):
            return {"fetched": ident}

    proto = make_as(fetcher=Fetcher())
    got = list(proto.crawl())
    assert got[0] == ("create", "c", {"fetched": "c"}, T4)
    assert proto.fetcher.enabled is True
    assert not [u for u in proto.session.requested if u.startswith(NS)]


def test_as_reports_progress():
    rec = Recorder()
    proto = make_as(progress=rec)
    list(proto.crawl())
    assert rec.descriptions() == ["src/collection"]
    assert rec.last_total() == 4
    assert rec.advanced() == 4


def test_as_without_progress_reports_nowhere():
    proto = make_as()
    assert proto.progress is harvester_mod.null_progress
    assert len(list(proto.crawl())) == 4


def test_as_start_page_skips_the_collection():
    proto = make_as(start_page=P1)
    assert [g[1] for g in proto.crawl()] == ["d"]
    assert COLL not in proto.session.requested


def test_as_multiple_collections_share_seen():
    pages = as_pages()
    COLL2 = "https://example.org/stream2/collection"
    Q1 = "https://example.org/stream2/page/1"
    pages[COLL2] = {"id": COLL2, "first": {"id": Q1}, "last": {"id": Q1}}
    pages[Q1] = {"id": Q1, "orderedItems": [item("Update", T1, "a"), item("Update", T1, "e")]}
    pages[f"{NS}e"] = record("e")
    rec = Recorder()
    proto = make_as(pages, progress=rec, activitystreams=[COLL, COLL2])
    assert [g[1] for g in proto.crawl()] == ["c", "b", "a", "d", "e"]
    assert rec.descriptions() == ["src/collection", "src/collection"]


def test_as_crawl_single_resets_state():
    proto = make_as()
    assert [g[1] for g in proto.crawl_single(COLL)] == ["c", "b", "a", "d"]
    assert [g[1] for g in proto.crawl_single(COLL)] == ["c", "b", "a", "d"]


# --- page cache ---------------------------------------------------------------


def test_as_page_cache_fills_then_serves_pages():
    cache = DictCache()
    proto = make_as()
    proto.page_cache = cache
    assert [g[1] for g in proto.crawl()] == ["c", "b", "a", "d"]
    assert set(cache) == {P1, P2}
    assert cache[P2]["data"]["orderedItems"][0]["object"]["id"].endswith("/a")  # stored unreversed

    # Second walk: the last page is fetched and matches, the rest come from the cache
    before = len(proto.session.requested)
    assert [g[1] for g in proto.crawl()] == ["c", "b", "a", "d"]
    fetched = proto.session.requested[before:]
    assert P2 in fetched and P1 not in fetched
    assert proto.cache_okay is True


def test_set_page_cache_from_source_key_and_base_config(caplog):
    cache = DictCache()
    cfgs = make_configs(external={"activitystreams": {"datacache": cache}})
    proto = ASProtocol(make_config(cfgs, activitystreams_cache_source="activitystreams"))
    proto.set_page_cache()
    assert proto.page_cache is cache

    cfgs.activitystreams_cache_source = "activitystreams"
    proto = ASProtocol(make_config(cfgs))
    proto.set_page_cache()
    assert proto.page_cache is cache

    # explicit assignment wins; a missing source warns and leaves it unset
    proto = ASProtocol(make_config(cfgs))
    proto.page_cache = "mine"
    proto.set_page_cache()
    assert proto.page_cache == "mine"
    proto = ASProtocol(make_config(make_configs(), activitystreams_cache_source="nope"))
    proto.set_page_cache()
    assert proto.page_cache is None
    assert "not a configured source" in caplog.text


def test_harvest_pages_fetches_this_slice_into_the_cache():
    pages = as_pages()
    pages[COLL] = {"id": COLL, "first": {"id": P1}, "last": {"id": P2}}
    cache = DictCache()
    rec = Recorder()
    proto = make_as(pages, progress=rec)
    proto.page_cache = cache
    proto.harvest_pages(0, 2)
    assert set(cache) == {P1}
    proto.harvest_pages(1, 2)
    assert set(cache) == {P1, P2}
    assert rec.descriptions() == ["src/pages", "src/pages"]
    assert rec.advanced() == 2


# --- GettyProtocol ------------------------------------------------------------


def test_getty_rewrites_vocab_uris_and_filters_other_vocabularies():
    gns = "http://vocab.getty.edu/aat/"
    pages = {
        COLL: {"id": COLL, "last": {"id": P1}},
        P1: {"id": P1, "orderedItems": [
            {"type": "Update", "endTime": T1, "object": {"id": "https://data.getty.edu/vocab/ulan/500000001"}},
            {"type": "Update", "endTime": T2, "object": {"id": "https://data.getty.edu/vocab/aat/300404670"}},
        ]},
        f"{gns}300404670": {"id": f"{gns}300404670", "type": "Type"},
    }
    rec = Recorder()
    proto = GettyProtocol(make_config(name="aat", namespace=gns))
    proto.session = FakeSession(pages)
    proto.progress = rec
    got = list(proto.crawl())
    assert got == [("update", "300404670",
                    fetched({"id": f"{gns}300404670", "type": "Type"}, "300404670", "aat"), T2)]
    assert rec.advanced() == 2  # one filtered out, one processed


# --- PmhProtocol --------------------------------------------------------------


def pmh_page(headers, token=None):
    hs = "".join(f"<header><identifier>{i}</identifier><datestamp>{d}</datestamp></header>" for i, d in headers)
    tk = f"<resumptionToken>{token}</resumptionToken>" if token else ""
    return f'<?xml version="1.0"?><OAI-PMH xmlns="http://www.openarchives.org/OAI/2.0/"><ListIdentifiers>{hs}{tk}</ListIdentifiers></OAI-PMH>'


def test_pmh_walks_pages_with_resumption_tokens_and_stops_at_last_harvest():
    class Fetcher:
        enabled = False

        def fetch(self, ident):
            return {"id": ident}

    endpoint = "https://pmh.example.org/oai"
    pages = {
        f"{endpoint}?verb=ListIdentifiers&metadataPrefix=lido": pmh_page([("oai:1", T4), ("oai:2", T3)], token="tok"),
        f"{endpoint}?verb=ListIdentifiers&resumptionToken=tok": pmh_page([("oai:3", T2), ("oai:4", T1)]),
    }
    rec = Recorder()
    proto = PmhProtocol(make_config(activitystreams=None, pmhEndpoint=endpoint, pmhMetadataPrefix="lido", fetcher=Fetcher()))
    proto.session = FakeSession(pages)
    proto.progress = rec
    assert list(proto.crawl()) == [
        ("update", "oai:1", {"id": "oai:1"}, T4),
        ("update", "oai:2", {"id": "oai:2"}, T3),
        ("update", "oai:3", {"id": "oai:3"}, T2),
        ("update", "oai:4", {"id": "oai:4"}, T1),
    ]
    assert rec.advanced() == 4
    assert [g[1] for g in proto.crawl(last_harvest=T4)] == ["oai:1"]
    assert len(proto.session.requested) == 3  # the second walk stopped on page one


# --- drivers ----------------------------------------------------------------


def test_driver_creates_its_protocol_in_init():
    h = ASHarvester(make_config())
    assert type(h.protocol) is ASProtocol
    assert h.protocol.progress is harvester_mod.null_progress
    assert type(ASHarvester(make_config(activitystreams=None, pmhEndpoint="https://x/oai")).protocol) is PmhProtocol
    assert type(PmhHarvester(make_config(pmhEndpoint="https://x/oai")).protocol) is PmhProtocol
    assert type(GettyHarvester(make_config()).protocol) is GettyProtocol
    assert Harvester is HarvestProtocol
    assert issubclass(GettyHarvester, ASHarvester) and issubclass(PmhHarvester, ASHarvester)


def test_driver_honours_harvest_protocol_class(monkeypatch):
    class MyProtocol(ASProtocol):
        pass

    monkeypatch.setattr(harvester_mod, "importObject", lambda p, roots=(): MyProtocol if p == "x.MyProtocol" else None)
    assert type(ASHarvester(make_config(harvestProtocolClass="x.MyProtocol")).protocol) is MyProtocol


def test_driver_crawl_passes_through_to_the_protocol():
    h = ASHarvester(make_config())
    h.protocol.session = FakeSession(as_pages())
    assert [g[1] for g in h.crawl(last_harvest=T3, refsonly=True)] == ["c", "b"]


def test_driver_harvest_pages_pass_through():
    h = ASHarvester(make_config())
    h.protocol.session = FakeSession(as_pages())
    h.protocol.page_cache = DictCache()
    h.harvest_pages(0, 1)
    assert set(h.protocol.page_cache) == {P1, P2}


def test_prepare_resolves_last_harvest_and_hands_progress_down():
    cache = DictCache(latest="2025-06-01T00:00:00")
    rec = Recorder()
    h = ASHarvester(make_config(datacache=cache)).prepare(0, 1, progress=rec)
    assert h.protocol.last_harvest == "2025-06-01T00:00:00"
    assert h.protocol.progress is rec
    assert h.my_slice == 0 and h.max_slice == 1

    h = ASHarvester(make_config(datacache=cache, last_harvest=T2)).prepare()
    assert h.protocol.last_harvest == T2

    h = ASHarvester(make_config(datacache=cache)).prepare(until=T3)
    assert h.protocol.last_harvest == T3

    h = ASHarvester(make_config(datacache=cache))
    h.until = T4
    assert h.prepare().protocol.last_harvest == T4

    # no datacache: the default stands
    assert ASHarvester(make_config()).prepare().protocol.last_harvest == harvester_mod.DEFAULT_LAST_HARVEST


class RecordFetcher:
    """Returns records the way the real Fetcher does: a dict with ``data``."""

    enabled = False

    def fetch(self, ident):
        return {"identifier": ident, "data": record(ident)}


def test_process_applies_changes_through_harvest_changes(tmp_path):
    datacache = DictCache()
    datacache["b"] = {"id": f"{NS}b", "type": "Person"}
    recordcache = DictCache()
    recordcache["b"] = {"id": "yuid-b"}
    datacache["a"] = record("a")   # already harvested: an update
    datacache.sets.clear()
    cfgs = make_configs(tmp_path)
    cfg = make_config(cfgs, datacache=datacache, recordcache=recordcache, fetcher=RecordFetcher())
    cfgs.internal["src"] = cfg
    h = ASHarvester(cfg).prepare(0, 1)
    h.protocol.session = FakeSession(as_pages())

    assert h.process() == 4
    assert [s[0] for s in datacache.sets] == ["c", "a", "d"]
    assert datacache.sets[0] == ("c", T4)
    assert datacache["c"]["data"] == record("c")
    assert "b" not in datacache and "b" not in recordcache
    # the stream is walked newest first; the delete's uri and type are read
    # from the datacache record before it goes
    assert change_log(tmp_path) == [
        {"change": "create", "identifier": "c", "uri": f"{NS}c", "type": "Person", "time": T4},
        {"change": "delete", "identifier": "b", "uri": f"{NS}b", "type": "Person", "time": ""},
        {"change": "update", "identifier": "a", "uri": f"{NS}a", "type": "Person", "time": T2},
        {"change": "create", "identifier": "d", "uri": f"{NS}d", "type": "Person", "time": T1},
    ]
    assert h.change_counts == {"create": 2, "update": 1, "delete": 1}
    assert isinstance(h.changes, harvester_mod.HarvestChanges)
    assert not hasattr(h, "idmap") and not hasattr(h.changes, "idmap")
    # nothing kept of the records stored: a long harvest holds none in memory
    assert not hasattr(h.changes, "changed")


def test_an_external_delete_removes_the_recordcache_row_by_qua_key(tmp_path):
    datacache, recordcache = DictCache(), DictCache()
    datacache["b"] = {"id": f"{NS}b", "type": "Person"}
    recordcache["b##quaPerson"] = {"id": "yuid-b"}
    recordcache["b"] = {"id": "kept"}
    cfg = make_config(make_configs(tmp_path), datacache=datacache, recordcache=recordcache,
                      type="external")
    h = ASHarvester(cfg)
    h.process_change("delete", "b", {}, T3)
    h.process_change("delete", "never", {}, T3)
    assert "b" not in datacache and "b##quaPerson" not in recordcache and "b" in recordcache
    # a record never harvested is logged without a uri or type
    assert change_log(tmp_path) == [
        {"change": "delete", "identifier": "b", "uri": f"{NS}b", "type": "Person", "time": T3},
        {"change": "delete", "identifier": "never", "uri": None, "type": None, "time": T3},
    ]


def test_a_failed_store_is_not_logged(tmp_path, caplog):
    class Broken(DictCache):
        def set(self, data, identifier=None, record_time=None):
            raise OSError("disk full")

    cfg = make_config(make_configs(tmp_path), datacache=Broken(), recordcache=DictCache())
    h = ASHarvester(cfg)
    h.process_change("update", "a", {"data": record("a")}, T2)
    assert change_log(tmp_path) == []
    assert h.change_counts == {"create": 0, "update": 0, "delete": 0}
    assert "Failed to process a" in caplog.text


def test_process_overwrite_false_keeps_existing(tmp_path):
    datacache = DictCache()
    datacache["a"] = {"old": True}
    cfg = make_config(make_configs(tmp_path), datacache=datacache, recordcache=DictCache(),
                      fetcher=RecordFetcher(), harvest_overwrite=False)
    h = ASHarvester(cfg).prepare()
    h.protocol.session = FakeSession(as_pages())
    h.process()
    assert datacache["a"]["data"] == {"old": True}
    assert [s[0] for s in datacache.sets] == ["c", "d"]
    # the record kept is not a change; b was never harvested
    assert [(e["change"], e["identifier"]) for e in change_log(tmp_path)] == [
        ("create", "c"), ("delete", "b"), ("create", "d")]


def test_get_record_list_writes_sorted_lists(tmp_path):
    pages = as_pages()
    pages[P1]["orderedItems"] = [item("Update", T1, "d"), item("Delete", T1, "c"), item("Update", T1, "b")]
    cfg = make_config(make_configs(tmp_path))
    h = ASHarvester(cfg)
    h.protocol.session = FakeSession(pages)
    records, deleted = h.get_record_list()
    assert records == {"a": T2, "c": T4, "d": T1}
    assert deleted == {"b": T3}
    assert (tmp_path / "all_src_uris.txt").read_text() == f"a\t{T2}\nc\t{T4}\nd\t{T1}\n"
    assert (tmp_path / "deleted_src_uris.txt").read_text() == f"b\t{T3}\n"
    assert not [u for u in h.protocol.session.requested if u.startswith(NS)]

    h2 = ASHarvester(cfg)
    h2.protocol.session = FakeSession(pages)
    records, deleted = h2.get_record_list(until=T3)
    assert records == {"c": T4} and deleted == {"b": T3}


def test_harvest_from_list_takes_this_workers_share(tmp_path):
    class Fetcher:
        enabled = False

        def __init__(self):
            self.asked = []

        def fetch(self, ident):
            self.asked.append(ident)
            return None if ident == "gone" else {"data": {"id": ident}}

    lines = [("a", T1), ("b", T2), ("c", T3), ("d", T4), ("gone", T4), ("fresh", T1)]
    (tmp_path / "all_src_uris.txt").write_text("".join(f"{i}\t{t}\n" for i, t in lines) + "\n")
    storage = DictCache()
    storage.insert_times["fresh"] = SimpleNamespace(isoformat=lambda: "2026-01-01T00:00:00")
    fetcher = Fetcher()
    cfg = make_config(make_configs(tmp_path), datacache=storage, fetcher=fetcher)
    rec = Recorder()

    h = ASHarvester(cfg).prepare(1, 2, progress=rec)
    assert h.harvest_from_list() == 2
    assert fetcher.asked == ["b", "d", "fresh"][:2] or fetcher.asked == ["b", "d"]
    assert sorted(storage) == ["b", "d"]
    assert fetcher.enabled is True
    assert rec.last_total() == 3  # 7 lines (one blank) // 2
    assert rec.advanced() == 3
    assert rec.descriptions() == ["src/list"]

    h = ASHarvester(cfg).prepare(0, 2)
    assert h.harvest_from_list() == 2
    assert sorted(storage) == ["a", "b", "c", "d"]
    assert "gone" in fetcher.asked and "fresh" not in fetcher.asked

    # explicit slices and a single worker
    storage.clear()
    assert ASHarvester(cfg).harvest_from_list(0, 1) == 4

    # missing list / no datacache / no fetcher are logged, not raised
    os.remove(tmp_path / "all_src_uris.txt")
    assert ASHarvester(cfg).harvest_from_list(0, 1) == 0
    assert ASHarvester(make_config(make_configs(tmp_path), fetcher=fetcher)).harvest_from_list(0, 1) == 0
    assert ASHarvester(make_config(make_configs(tmp_path), datacache=storage)).harvest_from_list(0, 1) == 0


def phase2_source(tmp_path, fetcher=None, **keys):
    """A source with "b" in its datacache and recordcache, and
    phase-1 lists: a, c to fetch; b and x (never harvested) deleted."""
    datacache = DictCache()
    datacache["b"] = {"id": f"{NS}b", "type": "Person"}
    recordcache = DictCache()
    recordcache["b"] = {"id": "yuid-b"}
    cfgs = make_configs(tmp_path)
    cfg = make_config(cfgs, datacache=datacache, recordcache=recordcache, **keys)
    if fetcher is not None:
        cfg["fetcher"] = fetcher
    cfgs.internal["src"] = cfg
    (tmp_path / "all_src_uris.txt").write_text(f"a\t{T2}\nc\t{T4}\n")
    (tmp_path / "deleted_src_uris.txt").write_text(f"b\t{T3}\nx\t{T1}\n")
    return cfg, datacache, recordcache


def test_harvest_from_list_applies_the_deletes_like_process(tmp_path):
    cfg, datacache, recordcache = phase2_source(tmp_path, RecordFetcher())
    datacache["c"] = record("c")    # harvested before, changed since: an update
    rec = Recorder()
    h = ASHarvester(cfg).prepare(0, 1, progress=rec)
    assert h.harvest_from_list() == 4  # two deletes (one of a record never harvested), two stored
    assert sorted(datacache) == ["a", "c"]
    assert "b" not in recordcache
    assert change_log(tmp_path) == [
        {"change": "delete", "identifier": "b", "uri": f"{NS}b", "type": "Person", "time": T3},
        {"change": "delete", "identifier": "x", "uri": None, "type": None, "time": T1},
        {"change": "create", "identifier": "a", "uri": f"{NS}a", "type": "Person", "time": T2},
        {"change": "update", "identifier": "c", "uri": f"{NS}c", "type": "Person", "time": T4},
    ]
    assert h.change_counts == {"create": 1, "update": 1, "delete": 2}
    assert rec.descriptions() == ["src/deletes", "src/list"]


def test_phase_2_stores_the_listed_time_as_the_record_time(tmp_path):
    cfg, datacache, _ = phase2_source(tmp_path, RecordFetcher())
    ASHarvester(cfg).prepare(0, 1).harvest_from_list()
    # as process() stores a change: the feed's time, not none
    assert datacache.sets == [("a", T2), ("c", T4)]


def test_phase_2_keeps_a_record_when_harvest_overwrite_is_false(tmp_path):
    cfg, datacache, _ = phase2_source(tmp_path, RecordFetcher(), harvest_overwrite=False)
    datacache["c"] = {"old": True}
    h = ASHarvester(cfg).prepare(0, 1)
    assert h.harvest_from_list() == 3       # two deletes, a stored; c kept
    assert datacache["c"]["data"] == {"old": True}
    assert [s[0] for s in datacache.sets] == ["a"]
    assert h.change_counts == {"create": 1, "update": 0, "delete": 2}


def test_phase_2_does_not_store_what_is_not_a_record(tmp_path, caplog):
    class BareFetcher:
        enabled = False

        def fetch(self, ident):
            return record(ident)    # the JSON alone, no {"data": ...}

    cfg, datacache, _ = phase2_source(tmp_path, BareFetcher())
    assert ASHarvester(cfg).prepare(0, 1).harvest_from_list() == 2   # the deletes
    assert sorted(datacache) == []
    assert "something other than a record" in caplog.text


def test_a_failed_store_in_phase_2_is_logged_and_not_counted(tmp_path, caplog):
    class Broken(DictCache):
        def set(self, data, identifier=None, record_time=None):
            raise OSError("disk full")

    cfg, _, _ = phase2_source(tmp_path, RecordFetcher())
    cfg["datacache"] = Broken()
    h = ASHarvester(cfg).prepare(0, 1)
    assert h.harvest_from_list() == 2       # the deletes (of records it never had)
    assert "Failed to process a" in caplog.text and "Failed to process c" in caplog.text
    assert h.change_counts["create"] == 0 and h.change_counts["update"] == 0


def test_each_worker_applies_its_share_of_the_deletes(tmp_path):
    cfg, datacache, recordcache = phase2_source(tmp_path, RecordFetcher())
    # worker 1 of 2 takes the second line: x, which was never harvested
    assert ASHarvester(cfg).prepare(1, 2).delete_from_list() == 1
    assert "b" in datacache
    assert ASHarvester(cfg).prepare(0, 2).delete_from_list() == 1
    assert "b" not in datacache


def test_no_delete_list_is_a_warning(tmp_path, caplog):
    cfg, datacache, _ = phase2_source(tmp_path, RecordFetcher())
    os.remove(tmp_path / "deleted_src_uris.txt")
    assert ASHarvester(cfg).prepare(0, 1).harvest_from_list() == 2
    assert "b" in datacache
    assert "No delete list for src" in caplog.text


def test_without_a_fetch_template_phase_2_fetches_namespace_urls(tmp_path, caplog):
    cfg, datacache, _ = phase2_source(tmp_path)
    h = ASHarvester(cfg).prepare(0, 1)
    h.protocol.session = FakeSession(as_pages())
    with caplog.at_level("INFO", logger="lux_pipeline"):
        assert h.harvest_from_list() == 4
    assert h.protocol.session.requested == [f"{NS}a", f"{NS}c"]
    # the record's data is stored, as process() stores a change
    assert datacache["c"]["data"] == record("c")
    assert f"fetching records from {NS}{{identifier}}" in caplog.text


def test_without_a_fetch_template_process_stores_records(tmp_path):
    # the old fallback yielded the bare JSON, which could not be stored
    datacache, recordcache = DictCache(), DictCache()
    cfg = make_config(make_configs(tmp_path), datacache=datacache, recordcache=recordcache)
    h = ASHarvester(cfg).prepare()
    h.protocol.session = FakeSession(as_pages())
    assert h.process() == 4
    assert [s[0] for s in datacache.sets] == ["c", "a", "d"]
    assert datacache["c"]["data"] == record("c")


def test_without_a_namespace_there_is_no_default_fetcher(tmp_path, caplog):
    cfg, datacache, _ = phase2_source(tmp_path, namespace="")
    assert ASHarvester(cfg).prepare(0, 1).harvest_from_list() == 2  # the deletes
    assert sorted(datacache) == []
    assert "no namespace to fetch records from" in caplog.text


# --- count_lines ----------------------------------------------------------------


def test_count_lines(tmp_path):
    p = tmp_path / "f.txt"
    p.write_text("a\nb\nc\n")
    with open(p) as fh:
        fh.readline()
        assert count_lines(fh) == 3
        assert fh.tell() == 0
    with open(p, "rb") as fh:
        assert count_lines(fh, limit=4) == -1

    class NoSeek(io.IOBase):
        def seek(self, *a):
            raise OSError("no")

    assert count_lines(NoSeek()) == -1


# --- set_endpoint (lux harvest --endpoint) ------------------------------------


def test_as_set_endpoint_walks_only_that_collection_ignoring_start_page():
    # a sibling host of the pages (as.example.org; pages on example.org): one site
    other = "https://as.example.org/as/collection.json"
    proto = make_as(start_page="https://example.org/as/page/1")
    proto.set_endpoint(other)
    assert proto.collections == [other]
    proto.prepare()
    assert proto.page is None
    pages = as_pages()
    pages[other] = pages[COLL]  # the same stream, served from the other URL
    proto.session = FakeSession(pages)
    got = list(proto.crawl())
    assert proto.session.requested[0] == other
    assert COLL not in proto.session.requested
    assert [ident for _, ident, _, _ in got] == ["c", "b", "a", "d"]


def test_pmh_set_endpoint():
    proto = PmhProtocol({"name": "p", "pmhEndpoint": "https://a.org/oai"})
    proto.set_endpoint("https://b.org/oai")
    assert proto.make_pmh_uri("ListIdentifiers").startswith("https://b.org/oai?verb=ListIdentifiers")


def test_driver_set_endpoint_reaches_the_protocol(caplog):
    h = ASHarvester(make_config())
    with caplog.at_level("INFO", logger="lux_pipeline"):
        h.set_endpoint("https://other.org/as/collection.json")
    assert h.protocol.collections == ["https://other.org/as/collection.json"]
    assert "instead of the configured feed" in caplog.text


def test_a_protocol_without_a_feed_url_says_so():
    with pytest.raises(NotImplementedError, match="cannot take a feed URL"):
        HarvestProtocol({"name": "x"}).set_endpoint("https://x.org")


# --- staying on the feed's site, timeouts (SEC6) ------------------------------


@pytest.mark.parametrize("url,site", [
    ("https://as.example.co.uk/stream", "example.co.uk"),
    ("http://data.example.co.uk/x/1", "example.co.uk"),
    ("https://other.co.uk/x", "other.co.uk"),
    ("https://co.uk/x", "co.uk"),
    ("https://data.getty.edu/a", "getty.edu"),
    ("https://vocab.getty.edu/a", "getty.edu"),
    ("http://169.254.169.254/latest/meta-data/", "169.254.169.254"),
    ("http://localhost:8080/x", "localhost"),
    ("https://EXAMPLE.org./x", "example.org"),
    ("ftp://example.org/x", None),
    ("file:///etc/passwd", None),
    ("not a url", None),
])
def test_site_of_is_the_registrable_domain(url, site):
    assert harvester_mod.site_of(url) == site


class TimedSession(FakeSession):
    """A FakeSession that records each request's timeout, and raises
    `fail[uri]` exceptions (one per call) before answering."""

    def __init__(self, pages, fail=None):
        super().__init__(pages)
        self.timeouts = {}
        self.fail = {k: list(v) for k, v in (fail or {}).items()}

    def get(self, uri, **kw):
        self.timeouts.setdefault(uri, kw.get("timeout"))
        if self.fail.get(uri):
            self.requested.append(uri)
            raise self.fail[uri].pop(0)
        return super().get(uri, **kw)


def test_a_page_on_another_site_is_not_fetched_and_ends_the_walk(caplog):
    pages = as_pages()
    pages[COLL] = {"id": COLL, "first": {"id": P1}, "last": {"id": "https://example.co.uk/page/9"}}
    proto = make_as(pages)
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        assert list(proto.crawl()) == []
    assert proto.session.requested == [COLL]
    assert "not on the site of" in caplog.text


def test_a_prev_link_off_the_site_is_not_followed(caplog):
    pages = as_pages()
    pages[P2] = dict(pages[P2], prev={"id": "http://169.254.169.254/latest/meta-data/"})
    proto = make_as(pages)
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        got = [ident for _, ident, _, _ in proto.crawl()]
    assert got == ["c", "b", "a"]
    assert not any("169.254" in u for u in proto.session.requested)


def test_a_sibling_host_of_the_same_organisation_is_followed():
    data = "https://data.example.org/stream/page/1"
    pages = as_pages()
    pages[P2] = dict(pages[P2], prev={"id": data})
    pages[data] = pages.pop(P1)
    proto = make_as(pages)
    assert [ident for _, ident, _, _ in proto.crawl()] == ["c", "b", "a", "d"]
    assert data in proto.session.requested


def test_a_record_the_feed_names_on_another_site_is_skipped(caplog):
    pages = as_pages()
    pages[P2] = dict(pages[P2], orderedItems=[
        {"type": "Update", "endTime": T4, "object": {"id": "https://evil.example.net/x"}},
        item("Update", T3, "a")])
    proto = make_as(pages, namespace="")   # no namespace: records come from the feed's URIs
    pages["https://example.org/data/a"] = record("a")
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        got = [ident for _, ident, _, _ in proto.crawl()]
    assert "https://example.org/data/a" in got
    assert "https://evil.example.net/x" not in proto.session.requested
    assert "not on the site of" in caplog.text


def test_requests_carry_their_timeouts_and_records_get_thirty_seconds():
    proto = make_as()
    proto.session = TimedSession(as_pages())
    list(proto.crawl())
    assert proto.session.timeouts[COLL] == (10, 120)
    assert proto.session.timeouts[P2] == (10, 120)
    assert proto.fetcher.timeout == (10, 30)
    assert proto.session.timeouts[f"{NS}a"] == (10, 30)


def test_a_page_that_times_out_is_asked_again(monkeypatch):
    import requests
    waits = []
    monkeypatch.setattr(network_http.time, "sleep", waits.append)
    proto = make_as()
    proto.session = TimedSession(as_pages(), fail={P2: [requests.Timeout("slow"), requests.Timeout("slow")]})
    assert [ident for _, ident, _, _ in proto.crawl()] == ["c", "b", "a", "d"]
    assert waits == [10, 30]


def test_a_page_that_never_answers_ends_the_walk(monkeypatch, caplog):
    import requests
    monkeypatch.setattr(network_http.time, "sleep", lambda s: None)
    proto = make_as()
    proto.session = TimedSession(as_pages(), fail={P2: [requests.Timeout("slow")] * 3})
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        assert list(proto.crawl()) == []
    assert proto.session.requested.count(P2) == 3
    assert P1 not in proto.session.requested


def test_pmh_requests_carry_the_page_timeout():
    endpoint = "https://pmh.example.org/oai"
    uri = f"{endpoint}?verb=ListIdentifiers&metadataPrefix=lido"
    proto = PmhProtocol(make_config(activitystreams=None, pmhEndpoint=endpoint, pmhMetadataPrefix="lido"))
    proto.session = TimedSession({uri: pmh_page([])})
    proto.fetch_pmh(uri)
    assert proto.session.timeouts[uri] == (10, 120)
