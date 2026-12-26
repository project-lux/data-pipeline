"""The base class of an artifact's generator (docs/artifacts.md).

An artifact is a file, or a few files made together, that a build reads and
that is neither source data nor configuration: the Getty vocabularies'
replaced ids, the language type overrides, the Google Sheet's CSVs. Its
configuration record (``"type": "artifact"``) names a `generatorClass`, a
subclass of `ArtifactGenerator`, and the `files` it writes; the rest of the
record is the generator's own (`required_keys`, `optional_keys`).

A generator reads public services or files, never a source's datacache, so
an artifact does not depend on which sources an installation has. One that
is by nature derived from a source's data names the sources in its record's
``sources`` (the class's `needs_sources` is the default), and
`Artifact.make` refuses to run it unless each is configured and its
datacache holds records; the generator gets their configurations as
`self.sources` and opens their caches in `generate`, never in ``__init__``.

An artifact that is downloaded rather than computed has no generator of its
own: its record carries a source's download keys and gets
`lux_pipeline.artifacts.download.Download`.

Generators are built only when an artifact is made (`Artifact.make`),
never by `Config.instantiate_all`, and like every component their
``__init__`` opens nothing.

A generator may also say how its files become entries of the compiled stores
(docs/artifacts.md, "Compiling"): `judgments`, `fix_rows`, `table_rows`,
`pairs`, each given ``{relative path: absolute path}`` of the made files. A
store (`lux_pipeline.artifacts.stores`) is an artifact whose record lists
its members in ``artifacts``; its generator gets them as `self.members`.
"""

import json
import logging
import os
import time

import requests

from lux_pipeline.process.base.downloader import USER_AGENT
from lux_pipeline.process.utils.io import compression_of, count_file_lines, strip_compression
from lux_pipeline.progress import null_progress

logger = logging.getLogger("lux_pipeline")

# a SPARQL query longer than this is posted, not put in the URL
MAX_URL_QUERY = 2000
# the first row of an artifact of pairs
PAIR_HEADER = ["from", "to"]


class ArtifactError(Exception):
    """An artifact could not be made, published or found."""


class ShrinkError(ArtifactError):
    """An artifact's new file has fewer rows than its ``maxShrink`` allows
    (`ArtifactCache.set`): ``--force`` replaces it anyway."""


class GrowthError(ArtifactError):
    """An artifact's new file has more rows than its ``maxGrowth`` allows
    (`ArtifactCache.set`): ``--force`` replaces it anyway."""


def said(why, do=None):
    """A reason and the step that mends it as one line of text: ``why: do``,
    or `why` alone (`Artifact.cannot_make`, `source_problems`)."""
    return f"{why}: {do}" if do else why


class ArtifactGenerator:
    # the record keys the generator cannot work without
    required_keys = ()
    # {key: default} for the ones it reads when they are there
    optional_keys = {}
    # the sources it reads, for an artifact derived from a source's data:
    # the default for a record with no "sources" of its own
    needs_sources = ()
    # what ``lux artifact --type NAME --read PATH`` may hand it, as
    # ``params["file"]``, to read for this run instead of what it reads by
    # default (the sheet: a workbook, or a directory of CSVs); None for a
    # generator that reads no file so given
    reads_file = None

    def __init__(self, config, cfgs, progress=null_progress, sources=None, members=None,
                 params=None, inputs=None):
        self.config = config
        self.configs = cfgs
        self.progress = progress
        self.name = config.get("name")
        # what the command making it adds for this run only, not configuration
        # (``lux artifact --read``); the generator says in `made_from` what it
        # made the artifact from, for the manifest entry
        self.params = params or {}
        # {name: source configuration} of the record's sources, checked to be
        # configured and loaded (Artifact.build_generator); nothing opened
        self.sources = sources or {}
        # a store's members, in the record's order: {name: (generator,
        # {relative path: absolute path})}, each checked to be made
        # (Artifact.build_generator); nothing opened
        self.members = members or {}
        # the artifacts the record's ``inputs`` names, each checked to be
        # made (Artifact.build_generator): {name: {relative path: absolute
        # path}}; nothing opened
        self.inputs = inputs or {}
        # what the generator read but did not use, for the manifest entry
        # (``left_out``) and a warning until it is made without them:
        # ``[{"origin": where, "problem": why}]`` (a store's bad rows)
        self.left_out = []

    def option(self, key):
        """The record's value for `key`, else the generator's default."""
        value = self.config.get(key)
        if value is None:
            value = self.optional_keys.get(key)
        return value

    def out_path(self, out_dir, rel):
        """Where file `rel` (one of the record's `files`) is written under
        `out_dir`, its directory made."""
        path = os.path.join(out_dir, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        return path

    def generate(self, out_dir):
        """Write every file in ``config["files"]`` under `out_dir` (a
        temporary directory, laid out as ``artifacts_dir`` is) and return
        ``{relative path: row count}``; a count may be None when the format
        has no rows to speak of."""
        raise NotImplementedError

    # --- what a member gives the compiled stores (docs/artifacts.md, "Compiling") ----------

    def judgments(self, files):
        """Yield ``(uri, judgment)`` for the entity judgments: a judgment is
        a dict with any of ``id`` (a replacement URI, or None: links to the
        URI are removed), ``type`` (a class) and ``replaces`` (the class
        ``type`` replaces), and optionally ``origin`` (a dict saying where in
        the member it came from, a sheet's row)."""
        return ()

    def fix_rows(self, files):
        """Yield record_fixes rows (dicts)."""
        return ()

    def table_rows(self, files):
        """Yield ``(table, key, value)`` or ``(table, key, value, origin)``
        for the rule tables (`lux_pipeline.artifacts.rules`): `table` the name a rule
        record's ``table`` reads, `origin` a dict saying where in the member
        the row is (``{"row": 12}``). The rule reading the table checks the
        row (`Rule.table_row`)."""
        return ()

    def pairs(self, files):
        """Yield ``(which, a, b)`` or ``(which, a, b, origin)``, `which`
        ``equivs`` or ``diffs``, `origin` a dict saying where in the member
        the pair is (``{"row": 12}``, ``{"line": 40}``)."""
        return ()

    def changed(self, entry):
        """Why what the artifact was made from changed since its manifest
        `entry` was written (a warning in `Artifact.stale`), or None.
        Only for an input the generator can check cheaply and offline (a
        file it copies); the default says nothing."""
        return None

    def blockers(self):
        """``[why]`` making the artifact would fail whatever the generator
        does, beyond its sources and members (`Artifact.cannot_make`):
        what only something else can make (an index fed by the load with no
        rows from one). Checked cheaply and offline; `blocker_steps` as
        text."""
        return [said(why, do) for why, do in self.blocker_steps()]

    def blocker_steps(self):
        """`blockers` as ``[(why, do)]``: `do` the command or step that
        mends it (``lux artifact`` shows it), or None. The default, none."""
        return []

    @classmethod
    def record_problems(cls, record):
        """What ``lux config check`` should say of this generator's own keys
        in `record` beyond their being there (`required_keys`): ``[]``, or
        problems as `config_checks.ArtifactCheck` gives them."""
        return []


# --- asking SPARQL endpoints --------------------------------------------------------------------


def _sparql_once(endpoint, query, timeout):
    resp = requests.get(endpoint, params={"query": query}, timeout=timeout,
                        headers={"Accept": "application/sparql-results+json",
                                 "User-Agent": USER_AGENT})
    if resp.status_code != 200:
        raise ArtifactError(f"{endpoint} answered {resp.status_code}: {resp.text[:200]}")
    try:
        js = json.loads(resp.text)
        bindings = js["results"]["bindings"]
    except (ValueError, KeyError, TypeError):
        raise ArtifactError(f"{endpoint} did not answer with a SPARQL JSON result: {resp.text[:200]}")
    if not isinstance(bindings, list):
        raise ArtifactError(f"{endpoint}: results.bindings is not a list")
    return resp.text, bindings


def sparql_json(endpoint, query, timeout=600, attempts=3, pause=10):
    """``(text, bindings)``: the SPARQL JSON result of `query` at `endpoint`
    as text, checked to be one (an endpoint in trouble answers with an HTML
    page, a Java stack trace or nothing at all, with a 200), and its
    bindings. Tried `attempts` times, `pause` seconds apart (doubling), on
    a bad answer or a network error; the last one's error is raised."""
    for attempt in range(1, attempts + 1):
        try:
            return _sparql_once(endpoint, query, timeout)
        except (ArtifactError, requests.RequestException) as e:
            if attempt == attempts:
                if isinstance(e, ArtifactError):
                    raise
                raise ArtifactError(f"{endpoint}: {type(e).__name__}: {e}")
            wait = pause * 2 ** (attempt - 1)
            logger.warning(f"{endpoint}: {e}; asking again in {wait}s ({attempt} of {attempts})")
            time.sleep(wait)


def _sparql_tsv_once(endpoint, query, path, timeout):
    headers = {"Accept": "text/tab-separated-values", "User-Agent": USER_AGENT}
    if len(query) > MAX_URL_QUERY:
        asked = requests.post(endpoint, data={"query": query}, timeout=timeout, stream=True,
                              headers=headers)
    else:
        asked = requests.get(endpoint, params={"query": query}, timeout=timeout, stream=True,
                             headers=headers)
    with asked as resp:
        if resp.status_code != 200:
            raise ArtifactError(f"{endpoint} answered {resp.status_code}: {resp.text[:200]}")
        with open(path, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                fh.write(chunk)
    with open(path, encoding="utf-8", errors="replace") as fh:
        head = fh.readline().rstrip("\r\n")
    names = head.split("\t") if head else []
    if not names or not all(n.startswith("?") and len(n) > 1 for n in names):
        raise ArtifactError(f"{endpoint} did not answer with a SPARQL TSV result: {head[:200]!r}")
    return [n[1:] for n in names]


def sparql_tsv(endpoint, query, path, timeout=600, attempts=3, pause=10):
    """The variables of the SPARQL TSV result of `query` at `endpoint`,
    streamed to the file at `path` (header line first), for an answer too
    big to hold as JSON (Wikidata's different-from pairs: a million rows).
    The first line is checked to be a header of ``?variables``; tried as
    `sparql_json` is. `tsv_iri` reads a cell."""
    for attempt in range(1, attempts + 1):
        try:
            return _sparql_tsv_once(endpoint, query, path, timeout)
        except (ArtifactError, requests.RequestException) as e:
            if attempt == attempts:
                if isinstance(e, ArtifactError):
                    raise
                raise ArtifactError(f"{endpoint}: {type(e).__name__}: {e}")
            wait = pause * 2 ** (attempt - 1)
            logger.warning(f"{endpoint}: {e}; asking again in {wait}s ({attempt} of {attempts})")
            time.sleep(wait)


def sparql_rows(endpoint, query, path, names, timeout=600):
    """Yield the cells of the variables `names` in each row of the SPARQL TSV
    answer to `query` (`sparql_tsv`; `tsv_iri` / `tsv_literal` read one),
    None for one a row is too short to have. The answer is streamed to the
    file at `path`, removed at the end; one without those variables is an
    `ArtifactError`."""
    try:
        got = sparql_tsv(endpoint, query, path, timeout=timeout)
        if not set(names) <= set(got):
            raise ArtifactError(f"{endpoint}: the answer has {', '.join(got)}, "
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


# --- counting rows, for the manifest and the shrink check -------------------------------------


def line_rows(path):
    """The lines in a text file, compressed or not as its name says (a
    CSV's rows, header included)."""
    return count_file_lines(path, compression_of(path))


# the kinds of file whose rows are their lines
LINE_SUFFIXES = (".csv", ".tsv", ".txt", ".nt", ".nq", ".jsonl", ".ndjson")


def file_rows(path):
    """The rows of a file whose kind its name says: lines for CSV, TSV,
    N-Triples and JSON lines (also gzipped), `json_rows` for JSON, None for
    anything else (an archive, a database)."""
    name, comp = strip_compression(str(path).lower())
    if name.endswith(LINE_SUFFIXES):
        return line_rows(path)
    if name.endswith(".json") and comp is None:
        try:
            return json_rows(path)
        except ValueError:
            return None
    return None


def json_rows(path):
    """The entries of a JSON file: a SPARQL result's bindings, an object's
    keys, a list's items; None for anything else."""
    with open(path, encoding="utf-8") as fh:
        js = json.load(fh)
    if isinstance(js, dict):
        bindings = js.get("results", {}).get("bindings") if isinstance(js.get("results"), dict) else None
        if isinstance(bindings, list):
            return len(bindings)
        return len(js)
    if isinstance(js, list):
        return len(js)
    return None
