"""Collector.collect crawls a record's equivalents through the sources'
acquirers. These pin the crawl -- the acquire calls, in order, and the
equivalents written -- for a chain with a repeat, a cycle, a refusal on
dates, an unknown URI and a different-from (as on main at ca7c16a9), so
that `done` (a set: membership only) changes nothing."""

from lux_pipeline.process.collector import Collector

A = "http://a.example/"
B = "http://b.example/"
C = "http://c.example/"


class Acquirer:
    def __init__(self, name, records, calls):
        self.name, self.records, self.calls = name, records, calls

    def acquire(self, identifier, cls, store=True):
        self.calls.append(f"{self.name}:{identifier}")
        rec = self.records.get(identifier)
        return {"data": rec} if rec else None


class Reconciler:
    def __init__(self, diffs):
        self.diffs = diffs

    def reconcile(self, uri, kind):
        return self.diffs.get(uri)


class Configs:
    external_uri_rewrites = {"https://other.example/": "http://other.example/"}
    other_external_matches = ["other.example/"]

    def __init__(self, sources):
        self.sources = sources

    def split_uri(self, uri):
        for src in self.sources:
            if uri.startswith(src["namespace"]):
                return (src, uri[len(src["namespace"]):])
        return None


def person(uri, born=None, *equivalents):
    rec = {"id": uri, "type": "Person", "_label": uri.rsplit("/", 1)[1],
           "equivalent": [{"id": e, "type": "Person"} for e in equivalents]}
    if born:
        rec["born"] = {"timespan": {"begin_of_the_begin": f"{born}-01-01T00:00:00"}}
    return rec


def collector(records, diffs=None):
    calls = []
    sources = [{"name": n, "namespace": ns, "acquirer": Acquirer(n, records.get(n, {}), calls)}
               for n, ns in (("a", A), ("b", B), ("c", C))]
    c = object.__new__(Collector)
    c.configs = Configs(sources)
    c.debug = False
    c.global_reconciler = Reconciler(diffs or {})
    c.debug_graph = {}
    c.acquirer_should_store = True
    return c, calls


def crawl(records, start, diffs=None):
    c, calls = collector(records, diffs)
    out = c.collect({"data": start})
    return calls, [e["id"] for e in out["data"]["equivalent"]]


def test_a_chain_with_repeats_and_a_cycle():
    records = {
        "a": {"1": person(f"{A}1", 1900, f"{B}1", f"{C}1")},
        "b": {"1": person(f"{B}1", 1900, f"{A}1", f"{C}1", f"{C}2")},
        "c": {"1": person(f"{C}1", 1901, f"{B}1"),
              "2": person(f"{C}2", 1902, f"{A}1", "https://other.example/9", "http://nowhere.example/3")},
    }
    start = person("https://lux.example/p", 1900, f"{A}1", f"{A}1")
    assert crawl(records, start) == (
        ["a:1", "b:1", "c:1", "c:2"],
        [f"{A}1", f"{B}1", f"{C}1", f"{C}2"])


def test_a_refusal_on_dates_is_not_written_and_its_equivalents_not_followed():
    records = {
        "a": {"1": person(f"{A}1", 1900, f"{B}1")},
        "b": {"1": person(f"{B}1", 1700, f"{C}1")},
        "c": {"1": person(f"{C}1", 1900)},
    }
    start = person("https://lux.example/p", 1900, f"{A}1")
    assert crawl(records, start) == (["a:1", "b:1"], [f"{A}1"])


def test_a_different_from_and_an_unknown_uri_are_left_out():
    records = {
        "a": {"1": person(f"{A}1", None, f"{B}1", f"{C}1")},
        "b": {"1": person(f"{B}1")},
        "c": {"1": person(f"{C}1")},
    }
    start = person("https://lux.example/p", None, "http://nowhere.example/1", f"{A}1")
    calls, eqs = crawl(records, start, diffs={f"{C}1": {f"{A}1"}})
    assert (calls, eqs) == (["a:1", "b:1"], [f"{A}1", f"{B}1"])


def test_a_missing_record_is_tried_once():
    records = {"a": {"1": person(f"{A}1", None, f"{B}9")},
               "b": {"2": person(f"{B}2", None, f"{B}9")}}
    start = person("https://lux.example/p", None, f"{A}1", f"{B}2")
    assert crawl(records, start) == (["a:1", "b:2", "b:9"], [f"{A}1", f"{B}2"])
