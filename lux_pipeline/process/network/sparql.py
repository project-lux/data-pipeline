"""SPARQL: asking one endpoint (`SparqlClient`), and reading the cells of a
TSV answer (`tsv_iri`, `tsv_literal`).

`SparqlClient` is an `http.HttpClient` for one endpoint, in the SPARQL 1.1
protocol:

* `select`: a query's JSON result, checked to be one, and its bindings;
* `tsv`: a query's TSV result streamed to a file, for an answer too big to
  hold as JSON, and `rows`, which reads the variables asked for from it;
* `update`: a SPARQL update.

An endpoint in trouble answers with an HTML page, a Java stack trace or
nothing at all, often with a 200, so every answer is checked for its shape
as well as its status, and a query is asked again (the client's `attempts`
and `pause`) on a bad answer as on a network error.

Every failure is the client's `error` class (`SparqlError` unless one is
given: an artifact's generator gives `ArtifactError`). What the error says
is made by `unreachable`, `refused` and `malformed`, which a subclass for
one kind of endpoint words its own way (QLever's, in
`lux_pipeline.storage.qlever.base`).
"""

import json
import logging
import os

import requests

from lux_pipeline.process.network.http import HttpClient

logger = logging.getLogger("lux_pipeline")

# a query longer than this is POSTed: endpoints (and what stands in front
# of them) refuse a long URL
MAX_URL_QUERY = 2000


class SparqlError(RuntimeError):
    """A SPARQL endpoint did not answer, or not with what was asked for."""


class SparqlClient(HttpClient):
    """One SPARQL endpoint at `endpoint`; `error` is the class its failures
    raise. The other settings are `HttpClient`'s: a query may take minutes,
    so the timeout is long."""

    timeout = 600
    error = SparqlError

    def __init__(self, endpoint, error=None, **kw):
        super().__init__(**kw)
        self.endpoint = endpoint
        if error is not None:
            self.error = error

    # --- what a failure says --------------------------------------------------------------------

    def unreachable(self, e):
        """The error for a request that got no answer (`e`)."""
        return self.error(f"{self.endpoint}: {type(e).__name__}: {e}")

    def refused(self, kind, resp):
        """The error for an answer to a `kind` (query, update) that is not
        a 200."""
        return self.error(f"{self.endpoint} answered {resp.status_code}: {resp.text[:200]}")

    def malformed(self, kind, what, text):
        """The error for a 200 that is not `what` (the result asked for);
        `text` is the start of it."""
        return self.error(f"{self.endpoint} did not answer with {what}: {text}")

    # --- asking ---------------------------------------------------------------------------------

    def ask(self, query, accept, **kw):
        """The response to `query`, asked for as `accept`: by GET, or by
        POST when the query is too long for a URL."""
        if len(query) > MAX_URL_QUERY:
            return self.post(self.endpoint, data={"query": query}, headers={"Accept": accept}, **kw)
        return self.get(self.endpoint, params={"query": query}, headers={"Accept": accept}, **kw)

    def again(self, once):
        """``once()``'s answer, asked again as the client's settings say
        when it fails; a network error at the last is `unreachable`."""
        try:
            return self.retrying(once, self.endpoint,
                                 errors=(self.error, requests.RequestException))
        except requests.RequestException as e:
            raise self.unreachable(e) from e

    def _select_once(self, query, timeout):
        resp = self.ask(query, "application/sparql-results+json", timeout=timeout)
        if resp.status_code != 200:
            raise self.refused("query", resp)
        try:
            bindings = json.loads(resp.text)["results"]["bindings"]
        except (ValueError, KeyError, TypeError):
            raise self.malformed("query", "a SPARQL JSON result", resp.text[:200])
        if not isinstance(bindings, list):
            raise self.error(f"{self.endpoint}: results.bindings is not a list")
        return resp.text, bindings

    def select(self, query, timeout=None):
        """``(text, bindings)``: the SPARQL JSON result of `query` as text,
        checked to be one, and its bindings."""
        return self.again(lambda: self._select_once(query, timeout))

    def _tsv_once(self, query, path, timeout):
        with self.ask(query, "text/tab-separated-values", timeout=timeout, stream=True) as resp:
            if resp.status_code != 200:
                raise self.refused("query", resp)
            with open(path, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=1 << 20):
                    fh.write(chunk)
        with open(path, encoding="utf-8", errors="replace") as fh:
            head = fh.readline().rstrip("\r\n")
        names = head.split("\t") if head else []
        if not names or not all(n.startswith("?") and len(n) > 1 for n in names):
            raise self.malformed("query", "a SPARQL TSV result", repr(head[:200]))
        return [n[1:] for n in names]

    def tsv(self, query, path, timeout=None):
        """The variables of the SPARQL TSV result of `query`, streamed to
        the file at `path` (header line first), for an answer too big to
        hold as JSON (Wikidata's different-from pairs: a million rows). The
        first line is checked to be a header of ``?variables``. `tsv_iri`
        and `tsv_literal` read a cell."""
        return self.again(lambda: self._tsv_once(query, path, timeout))

    def rows(self, query, path, names, timeout=None):
        """Yield the cells of the variables `names` in each row of the TSV
        answer to `query` (`tsv`), None for one a row is too short to have.
        The answer is streamed to the file at `path`, removed at the end;
        one without those variables is an error."""
        try:
            got = self.tsv(query, path, timeout=timeout)
            if not set(names) <= set(got):
                raise self.error(f"{self.endpoint}: the answer has {', '.join(got)}, "
                                 f"not {' and '.join(names)}")
            at = [got.index(n) for n in names]
            with open(path, encoding="utf-8") as fh:
                next(fh)
                for line in fh:
                    cells = line.rstrip("\r\n").split("\t")
                    yield tuple(cells[i] if i < len(cells) else None for i in at)
        finally:
            if os.path.exists(path):
                os.remove(path)

    def send(self, kind, timeout=None, **kw):
        """The JSON answer to one POST of a `kind` (query, update) to the
        endpoint, asked once: for an endpoint whose whole JSON answer is
        wanted, not a result's bindings."""
        try:
            resp = self.post(self.endpoint, timeout=timeout, **kw)
        except requests.RequestException as e:
            raise self.unreachable(e) from e
        if resp.status_code != 200:
            raise self.refused(kind, resp)
        try:
            return resp.json()
        except ValueError as e:
            raise self.malformed(kind, "JSON", resp.text[:300]) from e

    def update(self, sparql, timeout=None, **kw):
        """Send a SPARQL update (several operations separated by ``;`` are
        one request), once; its JSON answer."""
        return self.send("update", timeout, data=sparql.encode("utf-8"),
                         headers={"Content-Type": "application/sparql-update",
                                  "Accept": "application/json"}, **kw)


# --- the cells of a TSV answer ------------------------------------------------------------------

_TSV_ESCAPES = {"t": "\t", "n": "\n", "r": "\r", '"': '"', "'": "'", "\\": "\\"}


def tsv_literal(cell):
    """The lexical form of the literal a SPARQL TSV cell holds
    (``"7000084"``, ``"x"@en``, ``"1"^^<...>``; escapes undone), else None
    (an IRI, a blank node, nothing)."""
    cell = cell.strip()
    if len(cell) < 2 or cell[0] != '"':
        return None
    end = cell.rfind('"')
    if end == 0:
        return None
    body, out, k = cell[1:end], [], 0
    while k < len(body):
        c = body[k]
        if c == "\\" and k + 1 < len(body):
            out.append(_TSV_ESCAPES.get(body[k + 1], body[k + 1]))
            k += 2
        else:
            out.append(c)
            k += 1
    return "".join(out)


def tsv_iri(cell):
    """The IRI a SPARQL TSV cell holds (``<iri>``), else None (a literal,
    a blank node, nothing)."""
    cell = cell.strip()
    if len(cell) > 2 and cell[0] == "<" and cell[-1] == ">":
        return cell[1:-1]
    return None
