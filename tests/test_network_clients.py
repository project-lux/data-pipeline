"""The HTTP and SPARQL clients (`process/network/http.HttpClient`,
`process/network/sparql.SparqlClient`): one place for who the pipeline says
it is, how long it waits and how it asks again."""

import logging
from types import SimpleNamespace

import pytest
import requests

from lux_pipeline.process.network import http as network_http
from lux_pipeline.process.network.http import USER_AGENT, HttpClient
from lux_pipeline.process.network.sparql import (MAX_URL_QUERY, SparqlClient, SparqlError, tsv_iri,
                                                 tsv_literal)


@pytest.fixture
def asked(monkeypatch):
    """Every request made through `requests.get` / `requests.post`, each
    answered by the next of ``asked.answers`` (an exception is raised)."""
    seen = SimpleNamespace(calls=[], answers=[], waits=[])

    def ask(how):
        def go(url, **kw):
            seen.calls.append((how, url, kw))
            answer = seen.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        return go
    monkeypatch.setattr(network_http.requests, "get", ask("get"))
    monkeypatch.setattr(network_http.requests, "post", ask("post"))
    monkeypatch.setattr(network_http.time, "sleep", seen.waits.append)
    return seen


class Answer:
    def __init__(self, text="", status=200):
        self.text, self.status_code = text, status

    def json(self):
        import json
        return json.loads(self.text)

    def iter_content(self, chunk_size):
        yield self.text.encode()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


# --- HttpClient --------------------------------------------------------------------------------

def test_a_request_carries_the_clients_settings(asked):
    asked.answers = [Answer("a"), Answer("b")]
    client = HttpClient()
    assert client.get("https://x.org/a").text == "a"
    assert asked.calls[0] == ("get", "https://x.org/a", {
        "headers": {"User-Agent": USER_AGENT}, "verify": True, "timeout": (10, 60)})
    assert "lux-pipeline" in USER_AGENT and "github.com/project-lux" in USER_AGENT
    client = HttpClient(timeout=5, verify=False, headers={"Accept": "text/plain"}, user_agent="me")
    client.post("https://x.org/b", data="d")
    assert asked.calls[1] == ("post", "https://x.org/b", {
        "headers": {"User-Agent": "me", "Accept": "text/plain"}, "verify": False, "timeout": 5,
        "data": "d"})


def test_one_request_may_add_headers_and_take_its_own_time(asked):
    asked.answers = [Answer(), Answer()]
    client = HttpClient(headers={"Accept": "a", "X": "1"})
    client.get("https://x.org/", headers={"Accept": "b"}, timeout=1, stream=True)
    assert asked.calls[0][2] == {"headers": {"User-Agent": USER_AGENT, "Accept": "b", "X": "1"},
                                 "verify": True, "timeout": 1, "stream": True}
    client.get("https://x.org/")
    assert asked.calls[1][2]["headers"] == {"User-Agent": USER_AGENT, "Accept": "a", "X": "1"}


def test_a_session_carries_the_headers_and_every_request(monkeypatch):
    calls = []

    class Session:
        def __init__(self):
            self.headers = {}

        def get(self, url, **kw):
            calls.append((url, kw))
            return Answer("ok")
    monkeypatch.setattr(network_http.requests, "Session", Session)
    client = HttpClient(session=True, headers={"Accept": "a"})
    assert client.session.headers == {"User-Agent": USER_AGENT, "Accept": "a"}
    client.get("https://x.org/1")
    client.get("https://x.org/2", headers={"Range": "bytes=0-0"})
    assert calls == [("https://x.org/1", {"verify": True, "timeout": (10, 60)}),
                     ("https://x.org/2", {"headers": {"Range": "bytes=0-0"}, "verify": True,
                                          "timeout": (10, 60)})]
    assert HttpClient().session is None


def test_retrying_asks_again_waiting_longer_and_raises_the_last(asked, caplog):
    client = HttpClient(attempts=4, pause=3)
    answers = [requests.ConnectionError("down"), requests.Timeout("slow"), "got it"]

    def ask():
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert client.retrying(ask, "https://x.org") == "got it"
    assert asked.waits == [3, 6]
    assert "https://x.org: down; asking again in 3s (1 of 4)" in caplog.text
    assert "slow; asking again in 6s (2 of 4)" in caplog.text

    answers[:] = [requests.ConnectionError(str(n)) for n in range(4)]
    asked.waits.clear()
    with pytest.raises(requests.ConnectionError, match="3"):
        client.retrying(ask, "https://x.org")
    assert asked.waits == [3, 6, 12]


def test_retrying_leaves_other_errors_alone_and_waits_as_long_as_told(asked):
    client = HttpClient(attempts=3, pause=5)

    def broken():
        raise KeyError("not the network")
    with pytest.raises(KeyError):
        client.retrying(broken, "x")
    assert asked.waits == []

    class Later(Exception):
        after = 40
    answers = [Later(), Later(), "ok"]

    def ask():
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer
    assert client.retrying(ask, "x", errors=(Later,), wait_for=lambda e: e.after) == "ok"
    assert asked.waits == [40, 40]          # more than the 5 and 10 of its own


# --- SparqlClient ------------------------------------------------------------------------------

RESULT = '{"results": {"bindings": [{"a": {"value": "x"}}]}}'


def test_select_gives_the_text_and_the_bindings(asked):
    asked.answers = [Answer(RESULT)]
    client = SparqlClient("https://sparql.example/")
    assert client.select("SELECT ?a") == (RESULT, [{"a": {"value": "x"}}])
    how, url, kw = asked.calls[0]
    assert (how, url) == ("get", "https://sparql.example/")
    assert kw == {"params": {"query": "SELECT ?a"}, "verify": True, "timeout": 600,
                  "headers": {"User-Agent": USER_AGENT,
                              "Accept": "application/sparql-results+json"}}


def test_a_long_query_is_posted_whatever_is_asked_for(asked, tmp_path):
    long = "SELECT ?a" + " " * MAX_URL_QUERY
    asked.answers = [Answer(RESULT), Answer("?a\n<x>\n")]
    client = SparqlClient("https://sparql.example/")
    client.select(long)
    assert list(client.rows(long, str(tmp_path / "t"), ("a",))) == [("<x>",)]
    assert [(how, kw["data"]) for how, _, kw in asked.calls] == [("post", {"query": long})] * 2
    assert not (tmp_path / "t").exists()


@pytest.mark.parametrize("answers, says", [
    ([Answer("<html>busy</html>")] * 3, "did not answer with a SPARQL JSON result: <html>busy"),
    ([Answer("oops", 503)] * 3, "https://sparql.example/ answered 503: oops"),
    ([Answer('{"results": {"bindings": 3}}')] * 3, "results.bindings is not a list"),
    ([requests.ConnectionError("no route")] * 3,
     "https://sparql.example/: ConnectionError: no route"),
])
def test_a_bad_answer_is_asked_again_then_the_clients_error(asked, answers, says):
    asked.answers = list(answers)
    with pytest.raises(SparqlError, match=says):
        SparqlClient("https://sparql.example/").select("SELECT ?a")
    assert len(asked.calls) == 3 and asked.waits == [10, 20]


def test_a_good_answer_after_a_bad_one_is_used_and_the_error_class_is_the_callers(asked):
    class Mine(Exception):
        pass
    asked.answers = [Answer("busy", 500), Answer(RESULT)]
    assert SparqlClient("https://s/", error=Mine).select("q")[1] == [{"a": {"value": "x"}}]
    asked.answers = [Answer("busy", 500)]
    with pytest.raises(Mine, match="answered 500"):
        SparqlClient("https://s/", error=Mine, attempts=1).select("q")


def test_rows_gives_the_variables_asked_for_and_checks_the_header(asked, tmp_path):
    path = str(tmp_path / "t.tsv")
    asked.answers = [Answer('?b\t?a\n"1"\t<x>\n"2"\n')]
    client = SparqlClient("https://s/", attempts=1)
    assert list(client.rows("q", path, ("a", "b"))) == [("<x>", '"1"'), (None, '"2"')]
    assert asked.calls[0][2]["stream"] is True
    assert asked.calls[0][2]["headers"]["Accept"] == "text/tab-separated-values"
    asked.answers = [Answer("?b\n<x>\n")]
    with pytest.raises(SparqlError, match="the answer has b, not a"):
        list(client.rows("q", path, ("a",)))
    asked.answers = [Answer("<html>busy</html>\n")]
    with pytest.raises(SparqlError, match="did not answer with a SPARQL TSV result"):
        list(client.rows("q", path, ("a",)))
    assert not (tmp_path / "t.tsv").exists()


def test_an_update_is_posted_once_and_its_json_answer_returned(asked):
    asked.answers = [Answer('{"done": 1}')]
    client = SparqlClient("https://s/")
    assert client.update("INSERT DATA { <a> <b> <c> }", params={"access-token": "t"}) == {"done": 1}
    how, url, kw = asked.calls[0]
    assert how == "post" and kw["data"] == b"INSERT DATA { <a> <b> <c> }"
    assert kw["params"] == {"access-token": "t"}
    assert kw["headers"]["Content-Type"] == "application/sparql-update"
    asked.answers = [requests.ConnectionError("down")]
    with pytest.raises(SparqlError, match="https://s/: ConnectionError: down"):
        client.update("x")
    asked.answers = [Answer("not json")]
    with pytest.raises(SparqlError, match="did not answer with JSON: not json"):
        client.update("x")
    assert len(asked.calls) == 3 and asked.waits == []


def test_tsv_cells():
    assert tsv_iri(" <http://x/1> ") == "http://x/1" and tsv_iri('"x"') is None
    assert tsv_literal('"a\\tb"@en') == "a\tb" and tsv_literal("<http://x>") is None
    assert tsv_literal('"1"^^<http://www.w3.org/2001/XMLSchema#integer>') == "1"


# --- who asks through the client ----------------------------------------------------------------

def test_nothing_else_calls_requests_itself():
    """A request made with `requests` directly has no User-Agent of ours,
    and often no timeout: everything asks through `HttpClient`."""
    import re
    from pathlib import Path
    import lux_pipeline.config as config_module
    root = Path(config_module.__file__).parent
    # an unconfigured source, and a module's own demonstration
    known = {"sources/artic/mapper.py", "process/utils/xpath_ops.py"}
    direct = re.compile(r"\brequests\.(get|post|put|head|request|Session)\(")
    found = {str(p.relative_to(root)) for p in root.rglob("*.py")
             if direct.search(p.read_text()) and p.relative_to(root).parts[0] != "web"}
    assert found - known == {"process/network/http.py"}


def fetcher_config(**kw):
    return {"name": "src", "fetch": "https://x.org/{identifier}.json",
            "all_configs": SimpleNamespace(allow_network=True), **kw}


class OneSession:
    def __init__(self, answer=None):
        self.headers, self.calls, self.answer = {}, [], answer

    def get(self, url, **kw):
        self.calls.append((url, kw))
        return self.answer


def test_a_fetcher_asks_through_a_client_that_says_who_it_is():
    from lux_pipeline.process.base.fetcher import Fetcher
    from lux_pipeline.sources.wikimedia.fetcher import WmFetcher
    f = Fetcher(fetcher_config())
    assert f.session is f.client.session
    assert f.session.headers["User-Agent"] == USER_AGENT
    assert f.session.headers["Accept-Encoding"] == "gzip,deflate"
    f = Fetcher(fetcher_config(fetch_headers={"Accept": "application/ld+json"}))
    assert f.session.headers["Accept"] == "application/ld+json"
    wm = WmFetcher(fetcher_config())
    assert wm.session.headers["User-Agent"].startswith("Mozilla/5.0") and wm.enabled is False


def test_a_fetch_keeps_its_own_timeout_and_a_session_given_is_used():
    from lux_pipeline.process.base.fetcher import Fetcher
    f = Fetcher(fetcher_config())
    f.session = OneSession(SimpleNamespace(status_code=200, text='{"a": 1}',
                                           headers={"content-type": "application/json"}))
    assert f.fetch("7") == {"data": {"a": 1}, "source": "src", "identifier": "7"}
    assert f.session.calls == [("https://x.org/7.json",
                                {"allow_redirects": True, "timeout": 5, "verify": True})]


def test_a_feed_and_its_records_share_one_session():
    from lux_pipeline.process.base.harvester import ASProtocol
    proto = ASProtocol({"name": "src", "namespace": "https://x.org/",
                        "all_configs": SimpleNamespace(allow_network=True)})
    assert proto.session.headers["User-Agent"] == USER_AGENT
    assert proto.default_fetcher().session is proto.session
    proto.session = OneSession(SimpleNamespace(text='{"type": "OrderedCollection"}'))
    assert proto.fetch_json("https://x.org/feed", "collection") == {"type": "OrderedCollection"}
    # a collection's timeout is the feed walk's (SEC6), not the client's default
    assert proto.session.calls == [("https://x.org/feed", {"verify": True, "timeout": (10, 120)})]


def test_a_sequence_of_pauses_is_waited_in_turn_its_last_repeated(monkeypatch):
    waits = []
    monkeypatch.setattr(network_http.time, "sleep", waits.append)
    client = HttpClient(attempts=4, pause=(10, 30))
    tries = []

    def ask():
        tries.append(1)
        raise requests.Timeout("slow")
    with pytest.raises(requests.Timeout):
        client.retrying(ask, "a page")
    assert len(tries) == 4 and waits == [10, 30, 30]


def test_a_feed_page_is_asked_again_through_the_client_and_stays_on_its_site(monkeypatch, caplog):
    """SEC6's guards hold through the client: a page that times out is
    asked again with the page timeout and the walk's waits; a page on
    another site is never asked for."""
    from lux_pipeline.process.base.harvester import ASProtocol
    waits = []
    monkeypatch.setattr(network_http.time, "sleep", waits.append)
    proto = ASProtocol({"name": "src", "namespace": "https://x.org/",
                        "all_configs": SimpleNamespace(allow_network=True)})

    class Slow(OneSession):
        def __init__(self):
            super().__init__(SimpleNamespace(text='{"type": "OrderedCollection"}'))
            self.fail = [requests.Timeout("slow"), requests.ConnectionError("down")]

        def get(self, url, **kw):
            self.calls.append((url, kw))
            if self.fail:
                raise self.fail.pop(0)
            return self.answer
    proto.session = Slow()
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert proto.get("https://x.org/feed", "page").text == '{"type": "OrderedCollection"}'
    assert [kw["timeout"] for _, kw in proto.session.calls] == [(10, 120)] * 3
    assert waits == [10, 30] and "asking again in 10s" in caplog.text
    # a record is asked once
    proto.session = Slow()
    with pytest.raises(requests.Timeout):
        proto.get("https://x.org/data/1", "record")
    assert len(proto.session.calls) == 1
    # off the feed's site: refused before any request
    proto.origin = "https://x.org/feed"
    assert proto.on_site("https://evil.example.net/p", proto.origin, "page") is False
    assert proto.on_site("https://data.x.org/p", proto.origin, "page") is True
