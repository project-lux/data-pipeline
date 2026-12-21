"""The reference graph: which merged records reference which, in QLever.

``lux export --type refs`` writes, for every merged record, its type, the
merged records it references, its cluster's members and whether one of
them is internal, as N-Triples (``export_merged_recordcache_refs[_<n>].nt.gz``
in ``nt_dir``), with predicates in ``https://lux.collections.yale.edu/ns/``
(`NS`): ``recordType``, ``refs``, ``member``, ``internal``. This module is
the store those triples are loaded into and the questions an incremental
update asks of it (docs/refgraph.md): what a record references, what
references it, and whether it is still reachable from an internal record
within ``max_distance`` (the orphan rule).

The store is a QLever index of its own, run natively on the build machine
from ``<refgraph_dir>/Qleverfile`` (`ReferenceGraph.write_qleverfile`):
``lux refgraph build`` runs ``qlever index``, ``lux refgraph start`` runs
``qlever start --persist-updates`` (without it the updates an update run
makes are lost when the server stops). It is a build intermediate, like the
idmap snapshot, not an artifact. Settings are the machine's: ``LUX_REFGRAPH_DIR``
(``refgraph_dir``, default ``<indexes_dir>/refgraph``) and
``LUX_REFGRAPH_URL`` (``refgraph_url``, default ``http://localhost:7019``;
the Qleverfile's port is its port). The access token for updates is
generated once into ``<refgraph_dir>/access_token``, mode 0600, never in
the configuration.

Every HTTP request goes through `SparqlClient` (SPARQL 1.1 protocol: a
query as the form field ``query``, an update as an
``application/sparql-update`` body), so another SPARQL store could replace
QLever by replacing the lifecycle methods alone. Nothing here opens the
idmap or a Postgres cache, and nothing runs ``qlever`` until `build`,
`start` or `stop` is called.
"""

import json
import logging
import os
import re
import secrets
import shutil
import socket
import subprocess
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests

logger = logging.getLogger("lux_pipeline")

NS = "https://lux.collections.yale.edu/ns/"
PREFIX = f"PREFIX lux: <{NS}>\n"
P_TYPE, P_REFS, P_MEMBER, P_INTERNAL = (f"{NS}{p}" for p in
                                        ("recordType", "refs", "member", "internal"))

# the refs files `lux export --type refs` writes in nt_dir (gzipped unless
# --no-gz; `_<n>` with several workers)
REFS_FILE = re.compile(r"^export_merged_recordcache_refs(?:_\d+)?\.nt(?:\.gz)?$")

# the dataset's name in the Qleverfile: the index files' basename
# (lux_refgraph.index.*), and what `qlever stop` finds the server by
DATASET = "lux_refgraph"
DEFAULT_URL = "http://localhost:7019"
TOKEN_FILE = "access_token"
BUILT_FILE = "built.json"
QLEVERFILE = "Qleverfile"
# the refs files are linked here under their own names: qlever-control globs
# INPUT_FILES as patterns relative to the Qleverfile, and refuses an
# absolute path ("Non-relative patterns are unsupported")
INPUT_DIR = "input"
# Written into the Qleverfile's [server] section. The graph is small (no
# labels, no text), so these are modest; edit the Qleverfile between
# `lux refgraph build` and `start` to try others (build writes it again)
SERVER_SETTINGS = {"MEMORY_FOR_QUERIES": "8G", "CACHE_MAX_SIZE": "2G", "TIMEOUT": "600s"}

# an IRI that can go between < and > in a query as it is
_IRI = re.compile(r'^https?://[^\s<>"{}|^`\\]+$')
# colour and cursor codes in qlever's output
_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


class RefGraphError(RuntimeError):
    """The reference graph cannot answer: no server, a failed request, a
    failed ``qlever`` command, no files to build from."""


def iri(uri):
    """``<uri>`` for a query, or ValueError for anything that is not an
    http(s) IRI safe to put there as it is."""
    if not isinstance(uri, str) or not _IRI.match(uri):
        raise ValueError(f"not a usable IRI: {uri!r}")
    return f"<{uri}>"


def _write_private(path, text):
    """Write `text` to `path`, its owner's alone (0600) before anything is
    in it."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "w") as fh:
        fh.write(text)


def reach_pattern(node, max_distance, start=1):
    """The graph pattern "an internal record reaches `node` (an IRI or a
    variable) in `start`..`max_distance` ``refs`` edges": one explicit
    chain a distance, joined by UNION, each written from `node` outwards
    (``?h0 lux:refs <node> . ?h1 lux:refs ?h0 . ?h1 lux:internal true``).

    Not a property path: on the 900M-triple graph QLever 0.7 evaluates
    ``?r lux:refs{1,3} <node>`` (either way round, however the patterns
    are ordered) in 9 s, a fixed cost the size of the ``refs`` predicate,
    where this union takes ~60 ms (docs/incremental.md, "Spike results")."""
    terms = []
    for d in range(start, int(max_distance) + 1):
        hops = [f"?h{i}" for i in range(d)]
        chain = [f"{hops[0]} lux:refs {node}"]
        chain += [f"{hops[i]} lux:refs {hops[i - 1]}" for i in range(1, d)]
        chain.append(f"{hops[-1]} lux:internal true")
        terms.append("{ " + " . ".join(chain) + " }")
    return " UNION ".join(terms)


def _batches(items, size):
    batch = []
    for item in items:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def delete_operation(subjects):
    """The SPARQL Update operation deleting every triple about each of
    `subjects` (IRIs, `iri` checked)."""
    values = " ".join(iri(s) for s in subjects)
    return f"DELETE {{ ?s ?p ?o }} WHERE {{ VALUES ?s {{ {values} }} ?s ?p ?o }}"


def remove_updates(subjects, batch_size):
    """``(batch, text)`` for each request `ReferenceGraph.remove` sends:
    a DELETE of `batch_size` subjects at a time (`PREFIX` not added)."""
    for batch in _batches(subjects, batch_size):
        yield batch, delete_operation(batch)


def replace_updates(records, batch_size):
    """``(batch, text)`` for each request `ReferenceGraph.replace` sends,
    `batch_size` ``(subject, lines)`` records at a time: a DELETE of the
    batch's subjects, then (``;``) an ``INSERT DATA`` of their lines when
    there are any (`PREFIX` not added). `lux update`'s export writes the
    same text to its patch files (`process/update/export.py`)."""
    for batch in _batches(records, batch_size):
        subjects = [y for y, _ in batch]
        triples = [ln.strip() for _, lines in batch for ln in lines if ln.strip()]
        ops = [delete_operation(subjects)]
        if triples:
            ops.append("INSERT DATA {\n" + "\n".join(triples) + "\n}")
        yield batch, " ;\n".join(ops)


class SparqlClient:
    """The one place the reference graph talks HTTP: SPARQL queries and
    updates against `url`, updates carrying `token` (a callable, read when
    the first update is sent). Every failure to get an answer is a
    `RefGraphError`."""

    def __init__(self, url, token=None, timeout=600):
        self.url = url.rstrip("/") + "/"
        self.token = token
        self.timeout = timeout

    def _post(self, what, timeout=None, **kw):
        try:
            r = requests.post(self.url, timeout=timeout or self.timeout, **kw)
        except requests.RequestException as e:
            raise RefGraphError(f"the reference graph at {self.url} is not answering "
                                f"({type(e).__name__}); lux refgraph start starts it") from e
        if r.status_code != 200:
            raise RefGraphError(f"the reference graph at {self.url} refused the {what} "
                                f"(HTTP {r.status_code}): {r.text[:300]}")
        try:
            return r.json()
        except ValueError as e:
            raise RefGraphError(f"the reference graph at {self.url} answered the {what} "
                                f"with something not JSON: {r.text[:300]}") from e

    def query(self, sparql, timeout=None):
        """The JSON answer to a SPARQL query."""
        return self._post("query", timeout, data={"query": sparql},
                          headers={"Accept": "application/sparql-results+json"})

    def update(self, sparql, timeout=None):
        """Send a SPARQL update (several operations separated by ``;`` are
        one request); its JSON answer (QLever's has ``operations[]`` with
        their ``delta-triples``)."""
        token = self.token() if callable(self.token) else self.token
        return self._post("update", timeout, params={"access-token": token} if token else None,
                          data=sparql.encode("utf-8"),
                          headers={"Content-Type": "application/sparql-update",
                                   "Accept": "application/json"})


class ReferenceGraph:
    """The reference graph of the merged records (see the module's
    docstring). Records are named by their URIs (the YUID URIs the merged
    records have as ``id``)."""

    # subjects in one update request
    batch_size = 1000

    def __init__(self, cfgs):
        self.configs = cfgs
        self.directory = getattr(cfgs, "refgraph_dir", None) or \
            os.path.join(getattr(cfgs, "indexes_dir", None) or cfgs.data_dir, "refgraph")
        self.url = getattr(cfgs, "refgraph_url", None) or DEFAULT_URL
        self.nt_dir = getattr(cfgs, "nt_dir", None) or getattr(cfgs, "exports_dir", None)
        self.client = SparqlClient(self.url, token=self.token)

    # --- paths and settings ---------------------------------------------------------

    def path(self, name):
        return os.path.join(self.directory, name)

    def token(self):
        """The access token updates carry, generated into
        ``<dir>/access_token`` (0600) the first time it is asked for."""
        fn = self.path(TOKEN_FILE)
        try:
            with open(fn) as fh:
                token = fh.read().strip()
            if token:
                return token
        except FileNotFoundError:
            pass
        os.makedirs(self.directory, exist_ok=True)
        token = secrets.token_urlsafe(24)
        _write_private(fn, token + "\n")
        logger.info(f"reference graph: wrote a new access token to {fn}")
        return token

    def port(self):
        u = urlparse(self.url)
        return u.port or (443 if u.scheme == "https" else 80)

    # --- HTTP ---------------------------------------------------------------------

    def query(self, sparql, timeout=None):
        """The JSON answer to `sparql` (``PREFIX lux:`` added)."""
        return self.client.query(PREFIX + sparql, timeout)

    def ask(self, sparql, timeout=None):
        """True or False: an ASK query's answer."""
        answer = self.query(sparql, timeout)
        if "boolean" not in answer:
            raise RefGraphError(f"no boolean in the answer to an ASK: {str(answer)[:300]}")
        return bool(answer["boolean"])

    def select(self, sparql, timeout=None):
        """A SELECT's rows, each ``{variable: value}`` with the plain value
        (an IRI's text, a literal's lexical form); a variable a row leaves
        unbound is not in it."""
        answer = self.query(sparql, timeout)
        try:
            rows = answer["results"]["bindings"]
        except (KeyError, TypeError) as e:
            raise RefGraphError(f"no results in the answer to a SELECT: {str(answer)[:300]}") from e
        return [{k: v.get("value") for k, v in row.items()} for row in rows]

    def update(self, sparql, timeout=None):
        """Send a SPARQL update (``PREFIX lux:`` added); its JSON answer."""
        return self.client.update(PREFIX + sparql, timeout)

    def available(self):
        """True when the server answers a query; never raises."""
        try:
            self.client.query("ASK { ?s ?p ?o }", timeout=5)
            return True
        except RefGraphError:
            return False

    # --- reading ------------------------------------------------------------------

    def outbound(self, yuid):
        """The records `yuid` references."""
        return [r["o"] for r in self.select(f"SELECT ?o WHERE {{ {iri(yuid)} lux:refs ?o }}")]

    def inbound(self, yuid, limit=None):
        """The records referencing `yuid` (at most `limit`)."""
        q = f"SELECT ?s WHERE {{ ?s lux:refs {iri(yuid)} }}"
        if limit is not None:
            q += f" LIMIT {int(limit)}"
        return [r["s"] for r in self.select(q)]

    def members(self, yuid):
        """The source URIs of `yuid`'s cluster."""
        return [r["m"] for r in self.select(f"SELECT ?m WHERE {{ {iri(yuid)} lux:member ?m }}")]

    def record_type(self, yuid):
        """`yuid`'s class (``"Person"``), or None."""
        rows = self.select(f"SELECT ?t WHERE {{ {iri(yuid)} lux:recordType ?t }} LIMIT 1")
        return rows[0]["t"] if rows else None

    def is_internal(self, yuid):
        """True when a member of `yuid`'s cluster is an internal record."""
        return self.ask(f"ASK {{ {iri(yuid)} lux:internal true }}")

    def exists(self, yuid):
        """True when the graph has any triple about `yuid`."""
        return self.ask(f"ASK {{ {iri(yuid)} ?p ?o }}")

    def record(self, yuid):
        """``{"type", "internal", "refs", "members"}`` for `yuid` in one
        query, or None when the graph has nothing about it."""
        rows = self.select(f"SELECT ?p ?o WHERE {{ {iri(yuid)} ?p ?o }}")
        if not rows:
            return None
        rec = {"type": None, "internal": False, "refs": [], "members": []}
        for row in rows:
            p, o = row.get("p"), row.get("o")
            if p == P_TYPE:
                rec["type"] = o
            elif p == P_INTERNAL:
                rec["internal"] = o in ("true", "1")
            elif p == P_REFS:
                rec["refs"].append(o)
            elif p == P_MEMBER:
                rec["members"].append(o)
        return rec

    def reachable(self, yuid, max_distance=None):
        """The orphan rule: True when `yuid` is internal itself or an
        internal record reaches it through at most `max_distance`
        (default ``max_distance`` of the configuration) ``refs`` edges.
        Not a count of inbound references: two records referencing only
        each other are not reachable. A direct check first (most records
        kept are referenced by an internal one, and a record with millions
        of referrers always is), the longer chains (`reach_pattern`) only
        when it fails."""
        if max_distance is None:
            max_distance = getattr(self.configs, "max_distance", None)
            if max_distance is None:
                raise RefGraphError("no max_distance in the configuration to reach within")
        max_distance = int(max_distance)
        node = iri(yuid)
        if max_distance < 1:
            return self.is_internal(yuid)
        if self.ask(f"ASK {{ {{ {node} lux:internal true }} UNION {reach_pattern(node, 1)} }}"):
            return True
        if max_distance == 1:
            return False
        return self.ask(f"ASK {{ {reach_pattern(node, max_distance, start=2)} }}")

    def reachable_many(self, yuids, max_distance=None):
        """``{yuid: reachable}`` for each of `yuids`, one query a record.
        Not batched: with the candidates in a VALUES clause QLever 0.7
        evaluates the chains over the whole ``refs`` predicate first (a
        batch of 100 ran for minutes on the full graph), where one
        record's query takes ~60 ms."""
        return {y: self.reachable(y, max_distance) for y in yuids}

    def stats(self):
        """``{"triples": n}``: the graph's size, one query."""
        rows = self.select("SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }")
        return {"triples": int(rows[0]["n"]) if rows and rows[0].get("n") is not None else 0}

    # --- writing ------------------------------------------------------------------

    def remove(self, yuids):
        """Delete every triple about each of `yuids`, `batch_size`
        subjects a request. Returns how many subjects were sent."""
        sent = 0
        for batch, text in remove_updates(yuids, self.batch_size):
            self.update(text)
            sent += len(batch)
        if sent:
            logger.debug(f"reference graph: removed {sent} record(s)")
        return sent

    def replace(self, records):
        """For each ``(yuid, lines)`` of `records`, delete every triple
        about `yuid`, then insert `lines` (N-Triples, as ``lux export
        --type refs`` writes them): one request a batch of `batch_size`
        records. Returns how many records were sent."""
        sent = 0
        for batch, text in replace_updates(records, self.batch_size):
            self.update(text)
            sent += len(batch)
        if sent:
            logger.debug(f"reference graph: replaced {sent} record(s)")
        return sent

    # --- building and running (QLever) ----------------------------------------------

    def qlever(self):
        """The ``qlever`` executable, or None when it is not on PATH."""
        return shutil.which("qlever")

    def input_files(self):
        """The refs files in ``nt_dir``, sorted."""
        if not self.nt_dir or not os.path.isdir(self.nt_dir):
            return []
        return sorted(os.path.join(self.nt_dir, n) for n in os.listdir(self.nt_dir)
                      if REFS_FILE.match(n))

    def link_inputs(self, files):
        """Link `files` into ``<dir>/input/`` under their own names, the
        old links removed, and return the relative names the Qleverfile
        uses (``input/<name>``)."""
        d = self.path(INPUT_DIR)
        os.makedirs(d, exist_ok=True)
        for name in os.listdir(d):
            if REFS_FILE.match(name):
                os.remove(os.path.join(d, name))
        names = []
        for f in files:
            link = os.path.join(d, os.path.basename(f))
            os.symlink(os.path.abspath(f), link)
            names.append(f"{INPUT_DIR}/{os.path.basename(f)}")
        return names

    def qleverfile_text(self, files):
        """The Qleverfile for `files`, named relative to the directory
        (`link_inputs`)."""
        for f in files:
            if re.search(r"[\s$]", f) or os.path.isabs(f):
                raise RefGraphError(f"cannot name {f!r} in the Qleverfile (whitespace, $ or "
                                    f"an absolute path: qlever only takes relative patterns)")
        server = "\n".join(f"{k:<18} = {v}" for k, v in SERVER_SETTINGS.items())
        return (f"# Written by lux refgraph build (lux_pipeline/storage/refgraph.py), every\n"
                f"# build: the reference graph from lux export --type refs. docs/refgraph.md\n"
                f"\n[data]\n"
                f"NAME              = {DATASET}\n"
                f"DESCRIPTION       = LUX reference graph\n"
                f"FORMAT            = nt\n"
                f"\n[index]\n"
                f"INPUT_FILES     = {' '.join(files)}\n"
                f"CAT_INPUT_FILES = gzip -cdf ${{INPUT_FILES}}\n"
                f'SETTINGS_JSON   = {{ "num-triples-per-batch": 10000000, '
                f'"ascii-prefixes-only": false }}\n'
                f"\n[server]\n"
                f"PORT               = {self.port()}\n"
                f"ACCESS_TOKEN       = {self.token()}\n"
                f"{server}\n"
                f"\n[runtime]\n"
                f"SYSTEM = native\n")

    def write_qleverfile(self, files=None):
        """Write ``<dir>/Qleverfile`` (0600: it holds the access token) for
        `files` (default `input_files`), linked into ``<dir>/input/`` and
        named relatively (`link_inputs`). Returns its path."""
        files = self.input_files() if files is None else files
        os.makedirs(self.directory, exist_ok=True)
        fn = self.path(QLEVERFILE)
        _write_private(fn, self.qleverfile_text(self.link_inputs(files)))
        return fn

    def _run(self, *args):
        """Run ``qlever <args>`` in the directory, each line of its output
        logged at info as it comes; its exit status."""
        exe = self.qlever()
        if exe is None:
            raise RefGraphError("qlever is not on PATH (apt install qlever; docs/refgraph.md)")
        os.makedirs(self.directory, exist_ok=True)
        logger.info(f"reference graph: qlever {' '.join(args)} in {self.directory}")
        proc = subprocess.Popen([exe, *args], cwd=self.directory, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                text=True, errors="replace")
        for line in proc.stdout:
            line = _ANSI.sub("", line).rstrip()
            if line:
                logger.info(f"qlever: {line}")
        return proc.wait()

    def built(self):
        """``<dir>/built.json``: when the index was built and from which
        files; None when it never was."""
        try:
            with open(self.path(BUILT_FILE)) as fh:
                return json.load(fh)
        except (OSError, ValueError):
            return None

    def build(self, overwrite=True):
        """Build the index from the refs files (`input_files`): write the
        Qleverfile, drop the updates a server persisted against the old
        index, run ``qlever index``, record ``built.json``. A running
        server must be stopped first (``lux refgraph build`` does)."""
        files = self.input_files()
        if not files:
            raise RefGraphError(f"no refs files in {self.nt_dir}: lux export --type refs "
                                f"writes them")
        self.write_qleverfile(files)
        # QLever replays these onto whatever index it starts with
        for fn in (self.path(f"{DATASET}.update-triples"),):
            if os.path.exists(fn):
                logger.info(f"reference graph: removing the updates persisted for the old "
                            f"index, {fn}")
                os.remove(fn)
        start = time.time()
        code = self._run("index", *(["--overwrite-existing"] if overwrite else []))
        if code != 0:
            raise RefGraphError(f"qlever index failed (exit {code}); its output is in the log")
        info = {"built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "seconds": round(time.time() - start, 1),
                "files": [{"name": os.path.basename(f), "path": f,
                           "size": os.path.getsize(f), "mtime": os.path.getmtime(f)}
                          for f in files]}
        with open(self.path(BUILT_FILE), "w") as fh:
            json.dump(info, fh, indent=2)
        logger.info(f"reference graph: built from {len(files)} file(s) in {info['seconds']}s")
        return info

    def stale(self):
        """Why the index does not match the refs files now, or None:
        never built, a file added or gone, or one newer than when it was
        built (a later ``lux export --type refs``)."""
        info = self.built()
        if info is None:
            return "never built"
        now = {os.path.basename(f): f for f in self.input_files()}
        then = {f["name"]: f for f in info.get("files") or ()}
        if set(now) != set(then):
            return "the refs files are not the ones it was built from"
        for name, f in now.items():
            try:
                if os.path.getmtime(f) > then[name]["mtime"] or \
                        os.path.getsize(f) != then[name]["size"]:
                    return f"{name} is newer than the index"
            except OSError:
                return f"{name} cannot be read"
        return None

    def start(self):
        """Start the server (``qlever start --persist-updates``) unless
        something answers on its port already."""
        if self.built() is None:
            raise RefGraphError("the reference graph was never built: lux refgraph build")
        if self.running():
            logger.info(f"reference graph: already running at {self.url}")
            return False
        code = self._run("start", "--persist-updates")
        if code != 0:
            raise RefGraphError(f"qlever start failed (exit {code}); its output is in the log")
        return True

    def stop(self):
        """Stop the server (``qlever stop``)."""
        code = self._run("stop")
        if code != 0:
            raise RefGraphError(f"qlever stop failed (exit {code}); its output is in the log")
        return True

    def running(self):
        """True when something listens on the server's port (it may not
        be answering: `available`)."""
        u = urlparse(self.url)
        try:
            with socket.create_connection((u.hostname or "localhost", self.port()), timeout=2):
                return True
        except OSError:
            return False

    def status(self):
        """The graph's state as a dict, for ``lux refgraph status``."""
        info = self.built()
        out = {"qlever": self.qlever(), "directory": self.directory, "url": self.url,
               "nt_dir": self.nt_dir, "input_files": [os.path.basename(f)
                                                       for f in self.input_files()],
               "built_at": info.get("built_at") if info else None,
               "built_from": [f["name"] for f in info.get("files") or ()] if info else [],
               "stale": self.stale(), "running": self.running(), "answering": False,
               "triples": None}
        out["installed"] = out["qlever"] is not None
        if out["running"]:
            try:
                out["triples"] = self.stats()["triples"]
                out["answering"] = True
            except RefGraphError as e:
                out["error"] = str(e)
        return out

    def check(self):
        """``[(level, message)]``, level ``error`` or ``warning``: what
        stops the graph being used, and what is out of date."""
        problems = []
        if self.qlever() is None:
            problems.append(("error", "qlever is not on PATH (apt install qlever; "
                                      "docs/refgraph.md)"))
        if not self.input_files():
            problems.append(("error", f"no refs files in {self.nt_dir}: lux export --type refs "
                                      f"writes them"))
        stale = self.stale()
        if stale == "never built":
            problems.append(("error", "never built: lux refgraph build"))
        elif stale and self.input_files():
            problems.append(("warning", f"stale, run lux refgraph build: {stale}"))
        if not self.running():
            problems.append(("warning", f"the server is not running at {self.url}: "
                                        f"lux refgraph start"))
        elif not self.available():
            problems.append(("error", f"something listens at {self.url} but does not answer "
                                      f"SPARQL queries"))
        return problems
