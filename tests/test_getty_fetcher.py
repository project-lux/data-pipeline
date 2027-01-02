"""GettyFetcher.fetch's fallback to vocab.getty.edu: a replaced id is
followed; a response it cannot use is a failed fetch (None), not a row
with ``"data": None``."""

from types import SimpleNamespace

import pytest

from lux_pipeline.process.base.fetcher import Fetcher
from lux_pipeline.process.network.http import HttpClient
from lux_pipeline.sources.getty.fetcher import GettyFetcher


def fetcher(monkeypatch, body, status=200, found=()):
    """A fetcher whose first fetch finds only the ids in `found`, and whose
    fallback request answers `status` with `body`."""
    f = object.__new__(GettyFetcher)
    f.enabled = True
    f.name = "aat"
    f.networkmap = {}
    f.make_fetch_uri = lambda ident: f"https://data.getty.edu/vocab/aat/{ident}"
    f.client = HttpClient(session=True)
    f.session = SimpleNamespace(get=lambda url, **kw: SimpleNamespace(status_code=status, text=body))
    monkeypatch.setattr(Fetcher, "fetch", lambda self, ident: (
        {"data": {"id": f"http://vocab.getty.edu/aat/{ident}"}, "identifier": ident, "source": "aat"}
        if ident in found else None))
    return f


@pytest.mark.parametrize("body", ['{"error": "not found"}', '"text"', "null"])
def test_a_response_that_is_not_a_list_is_a_failed_fetch(monkeypatch, body):
    assert fetcher(monkeypatch, body).fetch("300000001") is None


def test_a_replaced_id_is_followed(monkeypatch):
    body = '[{"http://purl.org/dc/terms/isReplacedBy": [{"@id": "http://vocab.getty.edu/aat/300000002"}]}]'
    f = fetcher(monkeypatch, body, found=("300000002",))
    assert f.fetch("300000001")["identifier"] == "300000002"
    assert f.networkmap == {"https://data.getty.edu/vocab/aat/300000001": "300000002"}


def test_a_list_with_no_replacement_is_a_failed_fetch(monkeypatch):
    assert fetcher(monkeypatch, "[{}]").fetch("300000001") is None


def test_an_error_status_is_remembered(monkeypatch):
    f = fetcher(monkeypatch, "", status=404)
    assert f.fetch("300000001") is None
    assert f.networkmap == {"http://vocab.getty.edu/aat/300000001.jsonld": 404}
