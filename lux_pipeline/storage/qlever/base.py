"""What every store kept in a QLever index of its own shares, whatever it
is a store of.

`QleverStorage` is one index in one directory, run natively on the build
machine: built with ``qlever index`` from N-Triples files the pipeline
wrote, served by ``qlever start --persist-updates`` (without it the updates
made are lost when the server stops), asked and updated over HTTP. A
subclass says what it is called, which files it is built from and which
command runs it, and has the questions asked of it
(`storage/qlever/refgraph.ReferenceGraph`).

Every HTTP request goes through `SparqlClient` (SPARQL 1.1 protocol: a
query as the form field ``query``, an update as an
``application/sparql-update`` body), so another SPARQL store could replace
QLever by replacing the lifecycle methods alone. The access token for
updates is generated once into ``<directory>/access_token``, mode 0600,
never in the configuration. Nothing runs ``qlever`` until `build`, `start`
or `stop` is called.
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

from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.process.utils.io import write_private

logger = logging.getLogger("lux_pipeline")

TOKEN_FILE = "access_token"
BUILT_FILE = "built.json"
QLEVERFILE = "Qleverfile"
# the input files are linked here under their own names: qlever-control globs
# INPUT_FILES as patterns relative to the Qleverfile, and refuses an
# absolute path ("Non-relative patterns are unsupported")
INPUT_DIR = "input"

# an IRI that can go between < and > in a query as it is
_IRI = re.compile(r'^https?://[^\s<>"{}|^`\\]+$')
# colour and cursor codes in qlever's output
_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


class QleverError(RuntimeError):
    """The store cannot answer: no server, a failed request, a failed
    ``qlever`` command, no files to build from."""


def iri(uri):
    """``<uri>`` for a query, or ValueError for anything that is not an
    http(s) IRI safe to put there as it is."""
    if not isinstance(uri, str) or not _IRI.match(uri):
        raise ValueError(f"not a usable IRI: {uri!r}")
    return f"<{uri}>"


class SparqlClient:
    """The one place a QLever store talks HTTP: SPARQL queries and
    updates against `url`, updates carrying `token` (a callable, read when
    the first update is sent). Every failure to get an answer is a
    `QleverError`, which calls the store `name` and says `hint` when nothing
    answers."""

    def __init__(self, url, token=None, timeout=600, name="QLever", hint=""):
        self.url = url.rstrip("/") + "/"
        self.token = token
        self.timeout = timeout
        self.what = f"{name} at {self.url}"
        self.hint = f"; {hint}" if hint else ""

    def _post(self, what, timeout=None, **kw):
        try:
            r = requests.post(self.url, timeout=timeout or self.timeout, **kw)
        except requests.RequestException as e:
            raise QleverError(f"{self.what} is not answering "
                              f"({type(e).__name__}){self.hint}") from e
        if r.status_code != 200:
            raise QleverError(f"{self.what} refused the {what} "
                              f"(HTTP {r.status_code}): {r.text[:300]}")
        try:
            return r.json()
        except ValueError as e:
            raise QleverError(f"{self.what} answered the {what} "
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


class QleverStorage:
    """A store in a QLever index: see the module. `nt_dir` is where the
    files it is built from are."""

    # check's level for an index older than its files: a warning, the
    # store still answers about what it was built from
    STALE = "warning"

    # --- what a subclass says ---

    # what messages call it
    name = None
    # the command that builds, starts and stops it, for messages
    command = None
    # the dataset's name in the Qleverfile: the index files' basename
    # (<dataset>.index.*), and what `qlever stop` finds the server by
    dataset = None
    # the names of the files in nt_dir it is built from, a pattern; what
    # messages call them; and the command that writes them
    input_pattern = None
    input_name = "input files"
    input_command = None
    # the document that describes it
    docs = None
    # added before every query and update
    prefix = ""

    # --- settings, which a subclass may change ---

    # Written into the Qleverfile's [server] section. Edit the Qleverfile
    # between `build` and `start` to try others (build writes it again)
    server_settings = {"MEMORY_FOR_QUERIES": "8G", "CACHE_MAX_SIZE": "2G", "TIMEOUT": "600s"}
    # subjects in one update request
    batch_size = 1000

    def __init__(self, directory, url, nt_dir):
        self.directory = directory
        self.url = url
        self.nt_dir = nt_dir
        self.client = SparqlClient(self.url, token=self.token, name=f"the {self.name}",
                                   hint=f"{self.command} start starts it")

    # --- paths and settings ---------------------------------------------------------

    def path(self, name):
        return os.path.join(self.directory, name)

    # the names a server on this machine is reached by (`is_local`)
    LOCAL_HOSTS = ("localhost", "127.0.0.1", "::1")

    def is_local(self):
        """Whether the server is on this machine (its URL's host is a
        loopback name): its access token is this installation's to make
        (`lux initialize`); another's is its operator's, only read here."""
        return (urlparse(self.url).hostname or "localhost") in self.LOCAL_HOSTS

    def token_path(self):
        return self.path(TOKEN_FILE)

    def read_token(self):
        """The access token in ``<dir>/access_token``, or None when there is
        none yet: read, never made."""
        try:
            with open(self.token_path()) as fh:
                return fh.read().strip() or None
        except FileNotFoundError:
            return None

    def token(self):
        """The access token updates carry, generated into
        ``<dir>/access_token`` (0600) the first time it is asked for
        (``lux initialize`` asks for a local server's up front)."""
        token = self.read_token()
        if token:
            return token
        fn = self.token_path()
        os.makedirs(self.directory, exist_ok=True)
        token = secrets.token_urlsafe(24)
        write_private(fn, token + "\n")
        logger.info(f"{self.name}: wrote a new access token to {fn}")
        return token

    def port(self):
        u = urlparse(self.url)
        return u.port or (443 if u.scheme == "https" else 80)

    # --- HTTP ---------------------------------------------------------------------

    def query(self, sparql, timeout=None):
        """The JSON answer to `sparql` (`prefix` added)."""
        return self.client.query(self.prefix + sparql, timeout)

    def ask(self, sparql, timeout=None):
        """True or False: an ASK query's answer."""
        answer = self.query(sparql, timeout)
        if "boolean" not in answer:
            raise QleverError(f"no boolean in the answer to an ASK: {str(answer)[:300]}")
        return bool(answer["boolean"])

    def select(self, sparql, timeout=None):
        """A SELECT's rows, each ``{variable: value}`` with the plain value
        (an IRI's text, a literal's lexical form); a variable a row leaves
        unbound is not in it."""
        answer = self.query(sparql, timeout)
        try:
            rows = answer["results"]["bindings"]
        except (KeyError, TypeError) as e:
            raise QleverError(f"no results in the answer to a SELECT: {str(answer)[:300]}") from e
        return [{k: v.get("value") for k, v in row.items()} for row in rows]

    def update(self, sparql, timeout=None):
        """Send a SPARQL update (`prefix` added); its JSON answer."""
        return self.client.update(self.prefix + sparql, timeout)

    def available(self):
        """True when the server answers a query; never raises."""
        try:
            self.client.query("ASK { ?s ?p ?o }", timeout=5)
            return True
        except QleverError:
            return False

    def stats(self):
        """``{"triples": n}``: the store's size, one query."""
        rows = self.select("SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }")
        return {"triples": int(rows[0]["n"]) if rows and rows[0].get("n") is not None else 0}

    # --- writing ------------------------------------------------------------------

    def remove(self, subjects):
        """Delete every triple about each of `subjects`, `batch_size`
        subjects a request. Returns how many subjects were sent."""
        sent = 0
        for batch, text in self.remove_updates(subjects, self.batch_size):
            self.update(text)
            sent += len(batch)
        if sent:
            logger.debug(f"{self.name}: removed {sent} record(s)")
        return sent

    def replace(self, records):
        """For each ``(subject, lines)`` of `records`, delete every triple
        about the subject, then insert `lines` (N-Triples): one request a
        batch of `batch_size` records. Returns how many records were sent."""
        sent = 0
        for batch, text in self.replace_updates(records, self.batch_size):
            self.update(text)
            sent += len(batch)
        if sent:
            logger.debug(f"{self.name}: replaced {sent} record(s)")
        return sent

    @staticmethod
    def delete_operation(subjects):
        """The SPARQL Update operation deleting every triple about each of
        `subjects` (IRIs, `iri` checked)."""
        values = " ".join(iri(s) for s in subjects)
        return f"DELETE {{ ?s ?p ?o }} WHERE {{ VALUES ?s {{ {values} }} ?s ?p ?o }}"

    @staticmethod
    def remove_updates(subjects, batch_size):
        """``(batch, text)`` for each request `remove` sends: a DELETE of
        `batch_size` subjects at a time (`prefix` not added)."""
        for batch in in_batches(subjects, batch_size):
            yield batch, QleverStorage.delete_operation(batch)

    @staticmethod
    def replace_updates(records, batch_size):
        """``(batch, text)`` for each request `replace` sends,
        `batch_size` ``(subject, lines)`` records at a time: a DELETE of the
        batch's subjects, then (``;``) an ``INSERT DATA`` of their lines when
        there are any (`prefix` not added). `lux update`'s export writes the
        same text to its patch files (`process/update/export.py`)."""
        for batch in in_batches(records, batch_size):
            subjects = [y for y, _ in batch]
            triples = [ln.strip() for _, lines in batch for ln in lines if ln.strip()]
            ops = [QleverStorage.delete_operation(subjects)]
            if triples:
                ops.append("INSERT DATA {\n" + "\n".join(triples) + "\n}")
            yield batch, " ;\n".join(ops)

    # --- building and running ----------------------------------------------

    def qlever(self):
        """The ``qlever`` executable, or None when it is not on PATH."""
        return shutil.which("qlever")

    def _no_qlever(self):
        return f"qlever is not on PATH (apt install qlever; {self.docs})"

    def _no_inputs(self):
        return f"no {self.input_name} in {self.nt_dir}: {self.input_command} writes them"

    def input_files(self):
        """The files in ``nt_dir`` it is built from, sorted."""
        if not self.nt_dir or not os.path.isdir(self.nt_dir):
            return []
        return sorted(os.path.join(self.nt_dir, n) for n in os.listdir(self.nt_dir)
                      if self.input_pattern.match(n))

    def link_inputs(self, files):
        """Link `files` into ``<dir>/input/`` under their own names, the
        old links removed, and return the relative names the Qleverfile
        uses (``input/<name>``)."""
        d = self.path(INPUT_DIR)
        os.makedirs(d, exist_ok=True)
        for name in os.listdir(d):
            if self.input_pattern.match(name):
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
                raise QleverError(f"cannot name {f!r} in the Qleverfile (whitespace, $ or "
                                  f"an absolute path: qlever only takes relative patterns)")
        server = "\n".join(f"{k:<18} = {v}" for k, v in self.server_settings.items())
        return (f"# Written by {self.command} build (lux_pipeline/storage/qlever), every\n"
                f"# build: the {self.name} from {self.input_command}. {self.docs}\n"
                f"\n[data]\n"
                f"NAME              = {self.dataset}\n"
                f"DESCRIPTION       = LUX {self.name}\n"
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
        write_private(fn, self.qleverfile_text(self.link_inputs(files)))
        return fn

    def _run(self, *args):
        """Run ``qlever <args>`` in the directory, each line of its output
        logged at info as it comes, the access token in it as ``***``
        (qlever-control echoes the server's command line, ``-a <token>``);
        its exit status."""
        exe = self.qlever()
        if exe is None:
            raise QleverError(self._no_qlever())
        os.makedirs(self.directory, exist_ok=True)
        logger.info(f"{self.name}: qlever {' '.join(args)} in {self.directory}")
        proc = subprocess.Popen([exe, *args], cwd=self.directory, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                text=True, errors="replace")
        token = self.read_token()
        for line in proc.stdout:
            line = _ANSI.sub("", line).rstrip()
            if token:
                line = line.replace(token, "***")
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
        """Build the index from its `input_files`: write the Qleverfile, drop the
        updates a server persisted against the old index, run ``qlever
        index``, record ``built.json``. A running server must be stopped
        first (the command does)."""
        files = self.input_files()
        if not files:
            raise QleverError(self._no_inputs())
        self.write_qleverfile(files)
        # QLever replays these onto whatever index it starts with
        fn = self.path(f"{self.dataset}.update-triples")
        if os.path.exists(fn):
            logger.info(f"{self.name}: removing the updates persisted for the old index, {fn}")
            os.remove(fn)
        start = time.time()
        code = self._run("index", *(["--overwrite-existing"] if overwrite else []))
        if code != 0:
            raise QleverError(f"qlever index failed (exit {code}); its output is in the log")
        info = {"built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "seconds": round(time.time() - start, 1),
                "files": [{"name": os.path.basename(f), "path": f,
                           "size": os.path.getsize(f), "mtime": os.path.getmtime(f)}
                          for f in files]}
        with open(self.path(BUILT_FILE), "w") as fh:
            json.dump(info, fh, indent=2)
        logger.info(f"{self.name}: built from {len(files)} file(s) in {info['seconds']}s")
        return info

    def stale(self):
        """Why the index does not match its files now, or None: never
        built, a file added or gone, or one newer than when it was built."""
        info = self.built()
        if info is None:
            return "never built"
        now = {os.path.basename(f): f for f in self.input_files()}
        then = {f["name"]: f for f in info.get("files") or ()}
        if set(now) != set(then):
            return f"the {self.input_name} are not the ones it was built from"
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
            raise QleverError(f"the {self.name} was never built: {self.command} build")
        if self.running():
            logger.info(f"{self.name}: already running at {self.url}")
            return False
        code = self._run("start", "--persist-updates")
        if code != 0:
            raise QleverError(f"qlever start failed (exit {code}); its output is in the log")
        return True

    def stop(self):
        """Stop the server (``qlever stop``)."""
        code = self._run("stop")
        if code != 0:
            raise QleverError(f"qlever stop failed (exit {code}); its output is in the log")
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
        """The store's state as a dict, for the command's ``status``."""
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
            except QleverError as e:
                out["error"] = str(e)
        return out

    def check(self):
        """``[(level, message)]``, level ``error`` or ``warning``: what
        stops the store being used, and what is out of date (`STALE`)."""
        problems = []
        if self.qlever() is None:
            problems.append(("error", self._no_qlever()))
        if not self.input_files():
            problems.append(("error", self._no_inputs()))
        stale = self.stale()
        if stale == "never built":
            problems.append(("error", f"never built: {self.command} build"))
        elif stale and self.input_files():
            problems.append((self.STALE, f"stale, run {self.command} build: {stale}"))
        if not self.running():
            problems.append(("warning", f"the server is not running at {self.url}: "
                                        f"{self.command} start"))
        elif not self.available():
            problems.append(("error", f"something listens at {self.url} but does not answer "
                                      f"SPARQL queries"))
        return problems
