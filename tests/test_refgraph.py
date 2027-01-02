"""The reference graph (`lux_pipeline.storage.qlever.refgraph`) and `lux refgraph`.

Queries and updates go over real HTTP to a fake SPARQL server: a thread
answering the query shapes `ReferenceGraph` sends from a small in-memory
graph (the bounded property path by a breadth-first walk), and applying
its updates to it. ``qlever`` is a shell script put first on PATH that
records its arguments. No QLever, no database."""

import json
import inspect
import os
import re
import stat
import sys
import threading
from argparse import Namespace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry, refgraph as refgraph_cli
from lux_pipeline.cli._introspect import CommandSpec, groups
from lux_pipeline.config import Config
from lux_pipeline.config_schema import SETTING
from lux_pipeline.progress import Runs
from lux_pipeline.storage.qlever import refgraph
from lux_pipeline.storage.qlever.base import QleverClient, QleverError, QleverStorage
from lux_pipeline.storage.qlever.refgraph import NS, ReferenceGraph
from webui_fixtures import make_installation

D = "https://lux.collections.yale.edu/data/"
TYPE, REFS, MEMBER, INTERNAL = (f"{NS}{p}" for p in ("recordType", "refs", "member", "internal"))
TRUE = "true"


def y(name):
    return f"{D}{name}"


# --- the fake SPARQL server -----------------------------------------------------------------------


class Graph:
    """Triples as ``(s, p, o)`` with plain values, the server's state."""

    def __init__(self):
        self.triples = set()
        self.updates = []
        self.queries = []
        self.token = None
        self.fail = None

    def add(self, s, p, o):
        self.triples.add((s, p, o))

    def objects(self, s, p):
        return sorted(o for (ts, tp, o) in self.triples if ts == s and tp == p)

    def subjects(self, p, o):
        return sorted(s for (s, tp, to) in self.triples if tp == p and to == o)

    def internal(self, s):
        return (s, INTERNAL, TRUE) in self.triples

    def within(self, target, n):
        """True when an internal record reaches `target` in 1..n refs."""
        frontier = {s for (s, p, o) in self.triples if p == INTERNAL}
        seen = set()
        for _ in range(n):
            nxt = set()
            for s in frontier:
                for o in self.objects(s, REFS):
                    if o == target:
                        return True
                    if o not in seen:
                        seen.add(o)
                        nxt.add(o)
            frontier = nxt
        return False

    # each query shape ReferenceGraph sends, answered from the triples
    def answer(self, q):
        q = re.sub(r"^PREFIX[^\n]*\n", "", q).strip()
        uri = r"<([^>]+)>"
        # reachable's direct check: internal itself, or the one-hop chain
        m = re.fullmatch(rf"ASK \{{ \{{ {uri} lux:internal true \}} UNION "
                         rf"\{{ \?h0 lux:refs {uri} \. \?h0 lux:internal true \}} \}}", q)
        if m:
            t = m.group(1)
            return {"boolean": self.internal(t) or any(self.internal(s)
                                                       for s in self.subjects(REFS, t))}
        # reachable's longer chains: a UNION of one chain per distance, 2..N
        m = re.fullmatch(rf"ASK \{{ (\{{ \?h0 lux:refs {uri} .*) \}}", q)
        if m and "?h1 lux:refs ?h0" in q:
            n = q.count("lux:internal true") + 1          # start=2
            return {"boolean": self.within(m.group(2), n)}
        m = re.fullmatch(rf"ASK \{{ {uri} lux:internal true \}}", q)
        if m:
            return {"boolean": self.internal(m.group(1))}
        m = re.fullmatch(rf"ASK \{{ {uri} \?p \?o \}}", q)
        if m:
            return {"boolean": any(t[0] == m.group(1) for t in self.triples)}
        if q == "ASK { ?s ?p ?o }":
            return {"boolean": bool(self.triples)}
        m = re.fullmatch(rf"SELECT \?(\w) WHERE \{{ {uri} lux:(refs|member|recordType) \?\w \}}"
                         rf"(?: LIMIT 1)?", q)
        if m:
            var, s, p = m.groups()
            return select([var], [{var: o} for o in self.objects(s, NS + p)])
        m = re.fullmatch(rf"SELECT \?s WHERE \{{ \?s lux:refs {uri} \}}(?: LIMIT (\d+))?", q)
        if m:
            found = self.subjects(REFS, m.group(1))
            if m.group(2):
                found = found[:int(m.group(2))]
            return select(["s"], [{"s": s} for s in found])
        m = re.fullmatch(rf"SELECT \?p \?o WHERE \{{ {uri} \?p \?o \}}", q)
        if m:
            return select(["p", "o"], [{"p": p, "o": o} for (s, p, o) in sorted(self.triples)
                                       if s == m.group(1)])
        if q == "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }":
            return select(["n"], [{"n": str(len(self.triples))}])
        raise AssertionError(f"the fake server does not know this query: {q}")

    def apply(self, text):
        text = re.sub(r"^PREFIX[^\n]*\n", "", text)
        deleted = inserted = 0
        for op in re.split(r" ;\n", text):
            m = re.fullmatch(r"DELETE \{ \?s \?p \?o \} WHERE \{ VALUES \?s \{ (.*) \} \?s \?p \?o \}",
                             op.strip())
            if m:
                subjects = set(re.findall(r"<([^>]+)>", m.group(1)))
                gone = {t for t in self.triples if t[0] in subjects}
                self.triples -= gone
                deleted += len(gone)
                continue
            m = re.fullmatch(r"INSERT DATA \{\n(.*)\n\}", op.strip(), re.S)
            assert m, f"the fake server does not know this update: {op}"
            for line in m.group(1).splitlines():
                s, p, o = re.fullmatch(r'<([^>]+)> <([^>]+)> (.+) \.', line).groups()
                o = o[1:-1] if o.startswith("<") else re.match(r'"([^"]*)"', o).group(1)
                if (s, p, o) not in self.triples:
                    inserted += 1
                self.triples.add((s, p, o))
        return {"operations": [{"delta-triples": {"inserted": inserted, "deleted": deleted}}]}


def select(variables, rows):
    def term(v):
        return {"type": "uri" if v.startswith("http") else "literal", "value": v}
    return {"head": {"vars": variables},
            "results": {"bindings": [{k: term(v) for k, v in r.items()} for r in rows]}}


@pytest.fixture
def server():
    graph = Graph()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
            if graph.fail:
                return self.reply(graph.fail, {"error": "broken"})
            if self.headers.get("Content-Type", "").startswith("application/sparql-update"):
                token = parse_qs(urlparse(self.path).query).get("access-token", [None])[0]
                if token != graph.token:
                    return self.reply(403, {"error": "bad access token"})
                graph.updates.append(body)
                return self.reply(200, graph.apply(body))
            assert self.headers.get("Accept") == "application/sparql-results+json"
            q = parse_qs(body)["query"][0]
            graph.queries.append(q)
            return self.reply(200, graph.answer(q))

        def reply(self, code, data):
            out = json.dumps(data).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    graph.url = f"http://127.0.0.1:{httpd.server_address[1]}"
    yield graph
    httpd.shutdown()
    httpd.server_close()


def configs(tmp_path, url="http://127.0.0.1:9", max_distance=3):
    nt = tmp_path / "nt"
    nt.mkdir(exist_ok=True)
    return SimpleNamespace(refgraph_dir=str(tmp_path / "refgraph"), refgraph_url=url,
                           nt_dir=str(nt), indexes_dir=str(tmp_path / "indexes"),
                           data_dir=str(tmp_path), max_distance=max_distance,
                           log_dir=str(tmp_path / "logs"))


@pytest.fixture
def graph(server, tmp_path):
    g = ReferenceGraph(configs(tmp_path, server.url))
    server.token = g.token()
    return g


def chain(server):
    """object (internal) -> work -> concept -> broader -> top; two
    externals a <-> b referencing each other only; c internal itself."""
    for name, t in (("object", "HumanMadeObject"), ("work", "LinguisticObject"),
                    ("concept", "Type"), ("broader", "Type"), ("top", "Type"),
                    ("a", "Person"), ("b", "Person"), ("c", "Group")):
        server.add(y(name), TYPE, t)
    for s, o in (("object", "work"), ("work", "concept"), ("concept", "broader"),
                 ("broader", "top"), ("a", "b"), ("b", "a")):
        server.add(y(s), REFS, y(o))
    server.add(y("object"), INTERNAL, TRUE)
    server.add(y("c"), INTERNAL, TRUE)
    server.add(y("object"), MEMBER, "https://example.org/ycba/obj/1")
    server.add(y("object"), MEMBER, "http://vocab.getty.edu/aat/1")


# --- reading --------------------------------------------------------------------------------------


def test_reachable_is_the_bounded_path_from_an_internal_record(graph, server):
    chain(server)
    assert graph.reachable(y("object"))                  # internal itself
    assert graph.reachable(y("c"))
    assert graph.reachable(y("work"))                    # direct: the cheap check settles it
    assert not any("?h1" in q for q in server.queries)   # no longer chain asked
    assert graph.reachable(y("broader"))                 # 3 hops
    assert not graph.reachable(y("top"))                 # 4 hops, beyond max_distance 3
    assert graph.reachable(y("top"), max_distance=4)
    assert not graph.reachable(y("a")) and not graph.reachable(y("b"))  # only each other
    assert not graph.reachable(y("concept"), max_distance=1)
    assert graph.reachable_many([y("work"), y("top"), y("a")]) == \
        {y("work"): True, y("top"): False, y("a"): False}


def test_reach_pattern_is_one_chain_a_distance_from_the_record_outwards():
    # the shape measured at ~60 ms on the full graph (docs/incremental.md), not a property path
    assert refgraph.reach_pattern("<y>", 3) == (
        "{ ?h0 lux:refs <y> . ?h0 lux:internal true } UNION "
        "{ ?h0 lux:refs <y> . ?h1 lux:refs ?h0 . ?h1 lux:internal true } UNION "
        "{ ?h0 lux:refs <y> . ?h1 lux:refs ?h0 . ?h2 lux:refs ?h1 . ?h2 lux:internal true }")
    assert refgraph.reach_pattern("<y>", 3, start=2).count("lux:internal true") == 2
    assert refgraph.reach_pattern("<y>", 1, start=2) == ""
    assert "{1," not in refgraph.reach_pattern("<y>", 5)


def test_reads(graph, server):
    chain(server)
    assert graph.outbound(y("object")) == [y("work")]
    assert graph.inbound(y("a")) == [y("b")]
    server.add(y("c"), REFS, y("work"))
    assert graph.inbound(y("work")) == [y("c"), y("object")]
    assert len(graph.inbound(y("work"), limit=1)) == 1
    assert graph.members(y("object")) == ["http://vocab.getty.edu/aat/1",
                                          "https://example.org/ycba/obj/1"]
    assert graph.record_type(y("work")) == "LinguisticObject"
    assert graph.record_type(y("nothing")) is None
    assert graph.is_internal(y("object")) and not graph.is_internal(y("work"))
    assert graph.exists(y("a")) and not graph.exists(y("nothing"))
    assert graph.record(y("object")) == {
        "type": "HumanMadeObject", "internal": True, "refs": [y("work")],
        "members": ["http://vocab.getty.edu/aat/1", "https://example.org/ycba/obj/1"]}
    assert graph.record(y("nothing")) is None
    assert graph.stats() == {"triples": len(server.triples)}


def test_an_unsafe_iri_is_never_put_in_a_query(graph):
    for bad in ("https://x.org/a> } ; DROP ALL ; <x", "not a uri", None, "https://x.org/a b"):
        with pytest.raises(ValueError):
            graph.exists(bad)


# --- writing --------------------------------------------------------------------------------------


def test_remove_then_the_cascade_sees_the_orphans(graph, server):
    chain(server)
    graph.batch_size = 2
    assert graph.remove([y("object"), y("a"), y("b")]) == 3
    assert len(server.updates) == 2                      # 2 subjects, then 1
    assert all("access-token" not in u for u in server.updates)
    assert not graph.exists(y("object")) and not graph.exists(y("a"))
    assert not graph.reachable(y("work"))                # nothing internal reaches it now
    assert graph.exists(y("work"))                       # removing only touches subjects


def test_replace_deletes_the_subjects_then_inserts_their_lines(graph, server):
    chain(server)
    lines = [f"<{y('work')}> <{TYPE}> \"LinguisticObject\" .",
             f"<{y('work')}> <{REFS}> <{y('a')}> .",
             f"<{y('work')}> <{INTERNAL}> \"true\"^^<http://www.w3.org/2001/XMLSchema#boolean> .",
             ""]
    graph.batch_size = 1
    assert graph.replace([(y("work"), lines), (y("concept"), [])]) == 2
    assert len(server.updates) == 2
    assert graph.record(y("work")) == {"type": "LinguisticObject", "internal": True,
                                       "refs": [y("a")], "members": []}
    assert not graph.exists(y("concept"))                # replaced by nothing
    assert graph.reachable(y("a")) and graph.reachable(y("b"))


def test_a_server_not_answering_is_a_clear_error(tmp_path, server):
    g = ReferenceGraph(configs(tmp_path, "http://127.0.0.1:9"))
    with pytest.raises(QleverError, match="not answering.*lux refgraph start"):
        g.exists(y("a"))
    assert g.available() is False
    g = ReferenceGraph(configs(tmp_path, server.url))
    assert g.available() is True
    server.fail = 500
    with pytest.raises(QleverError, match="HTTP 500"):
        g.exists(y("a"))
    assert g.available() is False


def test_an_update_with_the_wrong_token_is_refused(graph, server):
    server.token = "something else"
    with pytest.raises(QleverError, match="HTTP 403"):
        graph.remove([y("a")])


def test_the_token_is_made_once_and_private(tmp_path):
    g = ReferenceGraph(configs(tmp_path))
    token = g.token()
    fn = Path(g.directory) / "access_token"
    assert stat.S_IMODE(fn.stat().st_mode) == 0o600
    assert fn.read_text().strip() == token and len(token) >= 24
    assert ReferenceGraph(configs(tmp_path)).token() == token


def test_reading_the_token_never_makes_one(tmp_path):
    g = ReferenceGraph(configs(tmp_path))
    assert g.read_token() is None and not Path(g.token_path()).exists()
    token = g.token()
    assert g.read_token() == token


@pytest.mark.parametrize("url, local", [("http://localhost:7019", True), ("http://127.0.0.1:9", True),
                                        ("http://[::1]:7019", True), ("https://qlever.example.org", False)])
def test_a_server_on_this_machine_is_local(tmp_path, url, local):
    assert ReferenceGraph(configs(tmp_path, url)).is_local() is local


# --- building and running (a fake qlever) ---------------------------------------------------------


FAKE_QLEVER = """#!/bin/sh
echo "$PWD|$*" >> "$QLEVER_LOG"
case "$1" in
  index)
    printf '\\033[1mBuilding the index\\033[0m\\n\\nDone\\n'
    : > lux_refgraph.index.pso
    exit "${QLEVER_INDEX_EXIT:-0}" ;;
esac
exit 0
"""


@pytest.fixture
def qlever(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    exe = bin_dir / "qlever"
    exe.write_text(FAKE_QLEVER)
    exe.chmod(0o755)
    log = tmp_path / "qlever.log"
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("QLEVER_LOG", str(log))

    def calls():
        return [line.split("|", 1) for line in log.read_text().splitlines()] if log.exists() else []
    return calls


def refs_files(cfgs, *names):
    paths = []
    for n in names:
        p = Path(cfgs.nt_dir) / n
        p.write_bytes(b"x")
        paths.append(str(p))
    return paths


def test_input_files_are_only_the_refs_exports(tmp_path):
    cfgs = configs(tmp_path)
    want = refs_files(cfgs, "export_merged_recordcache_refs_0.nt.gz",
                      "export_merged_recordcache_refs_1.nt.gz", "export_merged_recordcache_refs.nt")
    refs_files(cfgs, "export_merged_recordcache_qlever_0.nt.gz", "export_merged_recordcache.jsonl.gz",
               "export_merged_recordcache_refs_0.nt.gz.tmp")
    assert ReferenceGraph(cfgs).input_files() == sorted(want)


def test_build_writes_the_qleverfile_runs_qlever_index_and_records_it(tmp_path, qlever, caplog):
    cfgs = configs(tmp_path, "http://localhost:7123")
    files = refs_files(cfgs, "export_merged_recordcache_refs_0.nt.gz",
                       "export_merged_recordcache_refs_1.nt.gz")
    g = ReferenceGraph(cfgs)
    os.makedirs(g.directory)
    persisted = Path(g.directory) / "lux_refgraph.update-triples"
    persisted.write_text("old updates")
    with caplog.at_level("INFO", logger="lux_pipeline"):
        info = g.build()
    assert qlever() == [[os.path.realpath(g.directory), "index --overwrite-existing"]] or \
        qlever() == [[g.directory, "index --overwrite-existing"]]
    assert "qlever: Building the index" in caplog.text and "\x1b" not in caplog.text
    assert not persisted.exists()                       # never replayed onto the new index
    text = (Path(g.directory) / "Qleverfile").read_text()
    # relative to the Qleverfile, through links: qlever-control globs
    # INPUT_FILES as relative patterns and refuses absolute paths
    names = [os.path.basename(f) for f in files]
    assert f"INPUT_FILES     = {' '.join('input/' + n for n in names)}" in text
    for f, n in zip(files, names):
        link = Path(g.directory) / "input" / n
        assert link.is_symlink() and os.path.realpath(link) == os.path.realpath(f)
    with pytest.raises(QleverError):
        g.qleverfile_text(files)                        # absolute paths refused
    assert "CAT_INPUT_FILES = gzip -cdf ${INPUT_FILES}" in text
    assert "NAME              = lux_refgraph" in text and "FORMAT            = nt" in text
    assert "PORT               = 7123" in text and f"ACCESS_TOKEN       = {g.token()}" in text
    assert "SYSTEM = native" in text and '"ascii-prefixes-only": false' in text
    assert stat.S_IMODE((Path(g.directory) / "Qleverfile").stat().st_mode) == 0o600
    built = json.loads((Path(g.directory) / "built.json").read_text())
    assert built == info and [f["name"] for f in built["files"]] == \
        ["export_merged_recordcache_refs_0.nt.gz", "export_merged_recordcache_refs_1.nt.gz"]
    assert built["files"][0]["size"] == 1 and built["built_at"]
    assert g.stale() is None


def test_the_token_qlever_echoes_is_not_logged(tmp_path, monkeypatch, caplog):
    """qlever-control prints the server's command line, ``-a <token>``."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    exe = bin_dir / "qlever"
    exe.write_text('#!/bin/sh\necho "qlever-server -i lux_refgraph -p 7123 -a $(cat access_token)"\n')
    exe.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    g = ReferenceGraph(configs(tmp_path, "http://localhost:7123"))
    token = g.token()
    with caplog.at_level("INFO", logger="lux_pipeline"):
        assert g._run("start") == 0
    assert "qlever: qlever-server -i lux_refgraph -p 7123 -a ***" in caplog.text
    assert token not in caplog.text


def test_build_failures(tmp_path, qlever, monkeypatch):
    cfgs = configs(tmp_path)
    g = ReferenceGraph(cfgs)
    with pytest.raises(QleverError, match="no refs files"):
        g.build()
    refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    monkeypatch.setenv("QLEVER_INDEX_EXIT", "3")
    with pytest.raises(QleverError, match=r"qlever index failed \(exit 3\)"):
        g.build()
    assert g.built() is None
    monkeypatch.setenv("PATH", str(tmp_path / "nowhere"))
    with pytest.raises(QleverError, match="qlever is not on PATH"):
        g.build()


def test_start_and_stop(tmp_path, qlever, monkeypatch):
    cfgs = configs(tmp_path)
    g = ReferenceGraph(cfgs)
    with pytest.raises(QleverError, match="never built"):
        g.start()
    refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    g.build()
    monkeypatch.setattr(ReferenceGraph, "running", lambda self: False)
    assert g.start() is True
    g.stop()
    assert [args for _, args in qlever()] == ["index --overwrite-existing",
                                              "start --persist-updates", "stop"]
    monkeypatch.setattr(ReferenceGraph, "running", lambda self: True)
    assert g.start() is False                            # something answers there already


def test_check_levels(tmp_path, qlever, monkeypatch, server):
    cfgs = configs(tmp_path, "http://127.0.0.1:9")
    g = ReferenceGraph(cfgs)
    levels = lambda: [(lvl, msg.split(":")[0]) for lvl, msg in g.check()]
    assert levels() == [("error", "no refs files in " + cfgs.nt_dir),
                        ("error", "never built"),
                        ("warning", "the server is not running at http")]
    files = refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    g.build()
    assert levels() == [("warning", "the server is not running at http")]
    stamp = os.path.getmtime(files[0]) + 60
    os.utime(files[0], (stamp, stamp))
    # an error: lux update refuses it, and check exits 1
    assert levels()[0] == ("error", "stale, run lux refgraph build")
    g.build()
    # running and answering: nothing to say
    g.url = server.url
    g.client = QleverClient(server.url, token=g.token)
    assert g.check() == []
    server.fail = 500                                    # listening, not answering
    assert g.check() == [("error", f"something listens at {server.url} but does not answer "
                                   f"SPARQL queries")]
    monkeypatch.setenv("PATH", str(tmp_path / "nowhere"))
    assert levels()[0] == ("error", "qlever is not on PATH (apt install qlever; docs/refgraph.md)")


def test_status(tmp_path, qlever, server):
    cfgs = configs(tmp_path, server.url)
    g = ReferenceGraph(cfgs)
    server.token = g.token()
    st = g.status()
    assert st["installed"] and st["built_at"] is None and st["stale"] == "never built"
    assert st["running"] and st["answering"] and st["triples"] == 0
    refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    g.build()
    chain(server)
    st = g.status()
    assert st["built_from"] == ["export_merged_recordcache_refs.nt.gz"] and st["stale"] is None
    assert st["triples"] == len(server.triples)
    lines = refgraph_cli.status_lines(st)
    assert any(l.startswith("server:") and f"{len(server.triples):,} triples" in l for l in lines)


# --- settings -------------------------------------------------------------------------------------


def installation(tmp_path):
    root = make_installation(tmp_path)
    fn = root / "config_cache" / "base.json"
    base = json.loads(fn.read_text())
    for k in ("refgraph_dir", "refgraph_url"):
        base.pop(k, None)
    fn.write_text(json.dumps(base))
    return root


def test_settings_fall_back_and_come_from_the_environment(tmp_path, monkeypatch):
    assert SETTING["refgraph_dir"].variable == "LUX_REFGRAPH_DIR"
    assert SETTING["refgraph_url"].variable == "LUX_REFGRAPH_URL"
    root = installation(tmp_path)
    cfgs = Config(basepath=str(root))
    assert cfgs.refgraph_dir == os.path.join(cfgs.indexes_dir, "refgraph")
    assert cfgs.refgraph_url == "http://localhost:7019"
    g = ReferenceGraph(cfgs)
    assert g.directory == cfgs.refgraph_dir and g.port() == 7019

    monkeypatch.setenv("LUX_REFGRAPH_DIR", "graphs/refs")
    monkeypatch.setenv("LUX_REFGRAPH_URL", "http://graphs.internal:8890")
    cfgs = Config(basepath=str(root))
    assert cfgs.refgraph_dir == os.path.join(cfgs.base_dir, "graphs/refs")
    assert cfgs.settings_from_env["refgraph_url"] == "LUX_REFGRAPH_URL"
    assert ReferenceGraph(cfgs).port() == 8890


def test_nothing_runs_qlever_or_writes_when_it_is_made(tmp_path, qlever):
    cfgs = configs(tmp_path)
    ReferenceGraph(cfgs)
    assert qlever() == [] and not os.path.exists(cfgs.refgraph_dir)


def test_another_store_shares_nothing_of_the_reference_graphs(tmp_path, qlever):
    """QleverStorage is any store in QLever: its files, names and messages
    are the subclass's."""
    class Labels(QleverStorage):
        name, command, dataset = "label index", "lux labels", "lux_labels"
        input_pattern = re.compile(r"^labels.*\.nt$")
        input_name, input_command, docs = "label files", "lux export --type labels", "docs/l.md"

    nt = tmp_path / "nt"
    nt.mkdir()
    g = Labels(str(tmp_path / "labels"), "http://127.0.0.1:9", str(nt))
    assert ("error", f"no label files in {nt}: lux export --type labels writes them") in g.check()
    assert ("error", "never built: lux labels build") in g.check()
    with pytest.raises(QleverError, match="the label index at .* not answering.*lux labels start"):
        g.select("SELECT ?s WHERE { ?s ?p ?o }")
    (nt / "labels.nt").write_text("x")
    (nt / "export_merged_recordcache_refs.nt.gz").write_text("x")
    assert [f["name"] for f in g.build()["files"]] == ["labels.nt"]
    text = (tmp_path / "labels" / "Qleverfile").read_text()
    assert "lux_labels" in text and "DESCRIPTION       = LUX label index" in text
    base = inspect.getsource(sys.modules[QleverStorage.__module__].QleverStorage)
    assert "refgraph" not in text + base and "reference graph" not in text + base


# --- lux refgraph ---------------------------------------------------------------------------------


def run(cfgs, *argv):
    args = Namespace(command="refgraph")
    return refgraph_cli.CommandHandler(cfgs).process(args, list(argv))


def test_lux_refgraph_build_restarts_a_running_server(tmp_path, qlever, monkeypatch):
    cfgs = configs(tmp_path)
    refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    up = {"now": True}
    monkeypatch.setattr(ReferenceGraph, "running", lambda self: up["now"])
    real_stop = ReferenceGraph.stop

    def stop(self):
        up["now"] = False
        return real_stop(self)

    monkeypatch.setattr(ReferenceGraph, "stop", stop)
    info = run(cfgs, "build")
    assert info["files"][0]["name"] == "export_merged_recordcache_refs.nt.gz"
    assert [a for _, a in qlever()] == ["stop", "index --overwrite-existing",
                                        "start --persist-updates"]


def test_lux_refgraph_build_refuses_while_a_build_runs(tmp_path, qlever, monkeypatch):
    cfgs = configs(tmp_path)
    refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    monkeypatch.setattr(ReferenceGraph, "running", lambda self: False)
    calls = []
    monkeypatch.setattr(Runs, "refuse_while_building",
                        lambda runs, what, force: calls.append((what, force)))
    run(cfgs, "build", "--force")
    assert calls == [("refgraph build", True)]
    monkeypatch.setattr(Runs, "refuse_while_building",
                        lambda runs, what, force: (_ for _ in ()).throw(RuntimeError("a build is running")))
    with pytest.raises(RuntimeError, match="a build is running"):
        run(cfgs, "build")


def test_lux_refgraph_check_and_status(tmp_path, qlever, capsys):
    cfgs = configs(tmp_path)
    with pytest.raises(SystemExit) as e:
        run(cfgs, "check")
    assert e.value.code == 1
    out = capsys.readouterr().out
    assert "ERROR never built: lux refgraph build" in out and "WARN  the server is not running" in out
    with pytest.raises(SystemExit):
        run(cfgs, "check", "--json")
    assert {p["level"] for p in json.loads(capsys.readouterr().out)} == {"error", "warning"}
    refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    run(cfgs, "build")
    capsys.readouterr()
    assert run(cfgs, "check") == [("warning", f"the server is not running at {cfgs.refgraph_url}: "
                                              f"lux refgraph start")]
    run(cfgs, "status")
    out = capsys.readouterr().out
    assert "built:" in out and "server:      not running" in out
    # an export after the build: what lux update refuses, check exits 1 on
    files = refs_files(cfgs, "export_merged_recordcache_refs.nt.gz")
    stamp = os.path.getmtime(files[0]) + 60
    os.utime(files[0], (stamp, stamp))
    with pytest.raises(SystemExit) as e:
        run(cfgs, "check")
    assert e.value.code == 1
    assert "ERROR stale, run lux refgraph build: export_merged_recordcache_refs.nt.gz is " \
        "newer than the index" in capsys.readouterr().out
    run(cfgs, "build")
    capsys.readouterr()
    run(cfgs, "status", "--json")
    assert json.loads(capsys.readouterr().out)["built_from"] == \
        ["export_merged_recordcache_refs.nt.gz"]


def test_lux_refgraph_reads_the_configuration_uninstantiated(tmp_path, qlever, monkeypatch, capsys):
    cfgs = configs(tmp_path)
    calls = []

    def get_configs(*a, **kw):
        calls.append(kw)
        return cfgs

    monkeypatch.setattr(runtime, "get_configs", get_configs)
    assert entry.run(["refgraph", "status"]) == 0
    assert calls == [{"instantiate": False}]


def test_lux_refgraph_is_listed_and_build_asks_for_confirmation():
    assert "refgraph" in groups()["stores"]
    spec = CommandSpec.of("refgraph")
    assert spec.confirm_reason({"action": "build"}) is not None
    assert spec.confirm_reason({"action": "status"}) is None
