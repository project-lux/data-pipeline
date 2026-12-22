"""Tests for the base downloader (refactor item 14)."""

import hashlib
import http.server
import importlib
import json
import logging
import os
import threading
from functools import partial
from types import SimpleNamespace

import pytest
import requests

from lux_pipeline.process.base import downloader as dl_mod
from lux_pipeline.process.base.downloader import BaseDownloader
from lux_pipeline.process.base.transfers import HttpTransfer


class Recorder:
    """A progress callable that remembers every call."""

    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)

    def totals(self):
        return [c["total"] for c in self.calls if c.get("total") is not None]

    def advanced(self):
        return sum(c.get("advance", 0) for c in self.calls)

    def descriptions(self):
        return [c["description"] for c in self.calls if c.get("description")]


def make_config(dumps_dir=None, **keys):
    cfg = {"name": "src", "all_configs": SimpleNamespace(dumps_dir=dumps_dir)}
    cfg.update(keys)
    return cfg


def make_downloader(dumps_dir=None, **keys):
    return BaseDownloader(make_config(dumps_dir, **keys))


# --- get_urls -----------------------------------------------------------


def test_no_download_keys_gives_empty_list():
    assert make_downloader("/dumps").get_urls() == []
    assert make_downloader("/dumps").get_urls("records") == []


def test_remote_dump_file_pair():
    dl = make_downloader("/dumps", remoteDumpFile="https://x.org/a.gz", dumpFilePath="/abs/a.gz")
    assert dl.get_urls() == [{"url": "https://x.org/a.gz", "path": "/abs/a.gz"}]


def test_remote_dump_file_needs_both_keys():
    assert make_downloader("/dumps", remoteDumpFile="https://x.org/a.gz").get_urls() == []
    assert make_downloader("/dumps", dumpFilePath="/abs/a.gz").get_urls() == []


def test_relative_dump_file_path_resolves_against_dumps_dir():
    dl = make_downloader("/dumps", remoteDumpFile="https://x.org/a.gz", dumpFilePath="src/a.gz")
    assert dl.get_urls()[0]["path"] == "/dumps/src/a.gz"


def test_remote_dump_file_counts_as_records():
    dl = make_downloader("/dumps", remoteDumpFile="https://x.org/a.gz", dumpFilePath="/abs/a.gz")
    assert len(dl.get_urls("records")) == 1
    assert dl.get_urls("export") == []


def test_input_files_entries_by_type():
    dl = make_downloader(
        "/dumps",
        input_files={
            "records": [
                {"url": "https://x.org/r1.zip", "path": "r1.zip", "type": "zip/json"},
                {"url": "https://x.org/dir/r2.json.gz"},
                {"path": "local-only.json"},
            ],
            "export": [{"url": "https://x.org/ex.tgz", "path": "/elsewhere/ex.tgz"}],
        },
    )
    assert dl.get_urls("records") == [
        {"url": "https://x.org/r1.zip", "path": "/dumps/r1.zip"},
        {"url": "https://x.org/dir/r2.json.gz", "path": "/dumps/r2.json.gz"},
    ]
    assert dl.get_urls("export") == [{"url": "https://x.org/ex.tgz", "path": "/elsewhere/ex.tgz"}]
    assert len(dl.get_urls("all")) == 3
    assert dl.get_urls("other") == []


def test_both_shapes_combine():
    dl = make_downloader(
        "/dumps",
        remoteDumpFile="https://x.org/a.gz",
        dumpFilePath="a.gz",
        input_files={"records": [{"url": "https://x.org/b.gz"}]},
    )
    assert [u["path"] for u in dl.get_urls()] == ["/dumps/a.gz", "/dumps/b.gz"]


def test_per_source_dumps_dir_is_a_subdirectory():
    cfg = make_config("/dumps", input_files={"records": [{"url": "https://x.org/b.gz"}]})
    cfg["dumps_dir"] = "src"
    dl = BaseDownloader(cfg)
    assert dl.dumps_dir == "/dumps/src"
    assert dl.get_urls()[0]["path"] == "/dumps/src/b.gz"


def test_relative_path_without_dumps_dir_is_an_error():
    dl = make_downloader(None, input_files={"records": [{"url": "https://x.org/b.gz"}]})
    with pytest.raises(ValueError, match="dumps_dir"):
        dl.get_urls()


def test_works_without_base_init_fields():
    # A config with no all_configs or name, as a bare stub would be
    dl = BaseDownloader({"input_files": {"records": [{"url": "https://x.org/b.gz", "path": "/abs/b.gz"}]}})
    assert dl.get_urls() == [{"url": "https://x.org/b.gz", "path": "/abs/b.gz"}]


# --- verify_ssl ---------------------------------------------------------


def test_verify_ssl_defaults_true_and_reads_source_then_base():
    assert make_downloader("/d").verify_ssl() is True
    assert make_downloader("/d", download_verify_ssl=False).verify_ssl() is False
    cfg = make_config("/d")
    cfg["all_configs"].download_verify_ssl = False
    assert BaseDownloader(cfg).verify_ssl() is False
    cfg["download_verify_ssl"] = True
    assert BaseDownloader(cfg).verify_ssl() is True


# --- splash-page helpers --------------------------------------------------


ZENODO = {
    "hits": {
        "hits": [
            {"files": [{"links": {"self": "https://zenodo.org/api/records/1/files/v2.zip/content"}}]},
            {"files": [{"links": {"self": "https://zenodo.org/api/records/0/files/v1.zip/content"}}]},
        ]
    },
    "count": 2,
}


@pytest.fixture
def canned(monkeypatch):
    dl = make_downloader("/dumps")
    monkeypatch.setattr(dl, "fetch_webpage", lambda url: json.dumps(ZENODO))
    return dl


def test_get_value_from_json_dotted_and_slashed(canned):
    expect = "https://zenodo.org/api/records/1/files/v2.zip/content"
    assert canned.get_value_from_json("https://zenodo.org/api/x", "hits.hits[0].files[0].links.self") == expect
    assert canned.get_value_from_json("https://zenodo.org/api/x", "hits/hits[0]/files[0]/links/self") == expect
    assert canned.get_value_from_json("https://zenodo.org/api/x", "hits.hits[1].files[0].links.self").endswith("v1.zip/content")


def test_get_value_from_json_non_string_or_missing_is_none(canned, caplog):
    assert canned.get_value_from_json("u", "count") is None
    assert canned.get_value_from_json("u", "hits.hits[5].files") is None
    assert canned.get_value_from_json("u", "hits.nope.x") is None
    assert "cannot follow JSON path" in caplog.text


def test_get_value_from_json_bad_responses(monkeypatch):
    dl = make_downloader("/dumps")
    monkeypatch.setattr(dl, "fetch_webpage", lambda url: None)
    assert dl.get_value_from_json("u", "a") is None
    monkeypatch.setattr(dl, "fetch_webpage", lambda url: "not json")
    with pytest.raises(ValueError, match="parse"):
        dl.get_value_from_json("u", "a")
    monkeypatch.setattr(dl, "fetch_webpage", lambda url: "{}")
    with pytest.raises(ValueError, match="empty"):
        dl.get_value_from_json("u", "a")


def test_html_and_xml_helpers_are_explicit_stubs():
    dl = make_downloader("/dumps")
    with pytest.raises(NotImplementedError):
        dl.get_value_from_html("u", "//a")
    with pytest.raises(NotImplementedError):
        dl.get_value_from_xml("u", "//a")


def test_fetch_webpage_passes_verify_and_timeout(monkeypatch):
    seen = {}

    class Resp:
        text = "hello"

        def raise_for_status(self):
            pass

    def fake_get(url, **kw):
        seen.update(kw, url=url)
        return Resp()

    monkeypatch.setattr(dl_mod.requests, "get", fake_get)
    dl = make_downloader("/dumps", download_verify_ssl=False)
    assert dl.fetch_webpage("https://x.org/page") == "hello"
    assert seen["verify"] is False
    assert seen["timeout"] == BaseDownloader.timeout
    assert seen["headers"] == {"User-Agent": dl_mod.USER_AGENT}
    assert "lux-pipeline" in dl_mod.USER_AGENT


def test_fetch_webpage_failure_is_none(monkeypatch, caplog):
    def fake_get(url, **kw):
        raise requests.ConnectionError("no route")

    monkeypatch.setattr(dl_mod.requests, "get", fake_get)
    assert make_downloader("/dumps").fetch_webpage("https://x.org/page") is None
    assert "no route" in caplog.text


# --- process against a local HTTP server --------------------------------


class QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


class ShortHandler(QuietHandler):
    """Promise more bytes than are sent, then hang up."""

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", "4096")
        self.end_headers()
        self.wfile.write(b"x" * 1024)
        self.wfile.flush()
        self.close_connection = True


SIZE = 1024 * 1024


@pytest.fixture
def served(tmp_path):
    """Serve ``tmp_path/srv`` over HTTP on a background thread; yield (base_url, srv_dir)."""
    srv_dir = tmp_path / "srv"
    srv_dir.mkdir()
    (srv_dir / "big.bin").write_bytes(os.urandom(SIZE))
    handler = partial(QuietHandler, directory=str(srv_dir))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", srv_dir
    finally:
        server.shutdown()
        server.server_close()


def test_process_streams_to_part_then_renames(served, tmp_path):
    base_url, srv_dir = served
    target = tmp_path / "dumps" / "src" / "big.bin"
    rec = Recorder()
    dl = make_downloader(str(tmp_path / "dumps")).prepare(0, 1, progress=rec)
    assert dl.process({"url": f"{base_url}/big.bin", "path": str(target)}) == 1
    assert target.read_bytes() == (srv_dir / "big.bin").read_bytes()
    assert not target.with_name("big.bin.part").exists()
    assert rec.totals() == [SIZE]
    assert rec.advanced() == SIZE
    assert rec.descriptions()[0] == "src/big.bin"
    assert rec.calls[-1] == {"completed": SIZE}


def test_process_verifies_a_checksum(served, tmp_path):
    import hashlib
    base_url, srv_dir = served
    data = (srv_dir / "big.bin").read_bytes()
    dl = make_downloader(str(tmp_path))
    good = {"url": f"{base_url}/big.bin", "path": str(tmp_path / "a.bin"),
            "checksum": "md5:" + hashlib.md5(data).hexdigest()}
    assert dl.process(good) == 1
    bare = dict(good, path=str(tmp_path / "b.bin"), checksum=hashlib.md5(data).hexdigest().upper())
    assert dl.process(bare) == 1                       # bare hex is MD5, case-insensitive
    sha = dict(good, path=str(tmp_path / "c.bin"), checksum="sha256:" + hashlib.sha256(data).hexdigest())
    assert dl.process(sha) == 1
    bad = dict(good, path=str(tmp_path / "d.bin"), checksum="md5:" + "0" * 32)
    with pytest.raises(IOError, match="md5 checksum mismatch"):
        dl.process(bad)
    assert not (tmp_path / "d.bin").exists() and not (tmp_path / "d.bin.part").exists()


def test_parse_checksum(caplog):
    assert HttpTransfer.parse_checksum("md5:ABC") == ("md5", "abc")
    assert HttpTransfer.parse_checksum("abc") == ("md5", "abc")
    assert HttpTransfer.parse_checksum("SHA256:ff") == ("sha256", "ff")
    assert HttpTransfer.parse_checksum("") is None and HttpTransfer.parse_checksum(None) is None
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        assert HttpTransfer.parse_checksum("nope:ff") is None
    assert "Unknown checksum algorithm 'nope'" in caplog.text


def test_process_overwrite_false_keeps_existing(served, tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="lux_pipeline")
    base_url, _ = served
    target = tmp_path / "big.bin"
    target.write_bytes(b"old")
    rec = Recorder()
    dl = make_downloader(str(tmp_path)).prepare(progress=rec)
    assert dl.process({"url": f"{base_url}/big.bin", "path": str(target)}, overwrite=False) == 0
    assert target.read_bytes() == b"old"
    assert rec.advanced() == 0
    assert "not overwriting" in caplog.text


def test_process_overwrite_true_replaces_existing(served, tmp_path):
    base_url, srv_dir = served
    target = tmp_path / "big.bin"
    target.write_bytes(b"old")
    dl = make_downloader(str(tmp_path))
    assert dl.process({"url": f"{base_url}/big.bin", "path": str(target)}, overwrite=True) == 1
    assert target.read_bytes() == (srv_dir / "big.bin").read_bytes()


def test_process_http_error_raises_and_leaves_nothing(served, tmp_path):
    base_url, _ = served
    target = tmp_path / "missing.bin"
    dl = make_downloader(str(tmp_path))
    with pytest.raises(requests.HTTPError):
        dl.process({"url": f"{base_url}/missing.bin", "path": str(target)})
    assert not target.exists()
    assert not target.with_name("missing.bin.part").exists()


def test_process_short_transfer_raises_and_removes_part(tmp_path):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), ShortHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        target = tmp_path / "short.bin"
        dl = make_downloader(str(tmp_path))
        with pytest.raises(Exception):
            dl.process({"url": f"http://127.0.0.1:{server.server_address[1]}/short.bin", "path": str(target)})
    finally:
        server.shutdown()
        server.server_close()
    assert not target.exists()
    assert not target.with_name("short.bin.part").exists()


def test_process_passes_verify_and_timeout_to_requests(monkeypatch, tmp_path):
    seen = {}

    class Resp:
        headers = {"content-length": "6"}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size):
            yield b"abc"
            yield b"def"

    def fake_get(url, **kw):
        seen.update(kw)
        return Resp()

    monkeypatch.setattr(dl_mod.requests, "get", fake_get)
    target = tmp_path / "x.bin"
    dl = make_downloader(str(tmp_path), download_verify_ssl=False)
    assert dl.process({"url": "https://x.org/x.bin", "path": str(target)}) == 1
    assert target.read_bytes() == b"abcdef"
    assert seen == {"stream": True, "timeout": BaseDownloader.timeout, "verify": False,
                    "headers": {"User-Agent": dl_mod.USER_AGENT}}


# --- acceptance: the pleiades downloader imports --------------------------


def test_pleiades_downloader_imports():
    mod = importlib.import_module("lux_pipeline.sources.pleiades.downloader")
    assert issubclass(mod.PleiadesDownloader, BaseDownloader)


# --- decompress: saved as it will be read --------------------------------


def test_input_files_decompress_is_passed_and_checked():
    dl = make_downloader("/dumps", input_files={"records": [
        {"url": "https://x.org/a.db.bz2", "path": "a.db", "decompress": "bz2"}]})
    assert dl.get_urls() == [{"url": "https://x.org/a.db.bz2", "path": "/dumps/a.db", "decompress": "bz2"}]
    bad = make_downloader("/dumps", input_files={"records": [
        {"url": "https://x.org/a.db.xz", "path": "a.db", "decompress": "xz"}]})
    with pytest.raises(ValueError, match="decompress 'xz'; one of bz2, gz"):
        bad.get_urls()


@pytest.mark.parametrize("kind", ["bz2", "gz"])
def test_process_decompresses_as_it_streams(served, tmp_path, kind):
    import bz2
    import gzip
    import hashlib
    compress = bz2.compress if kind == "bz2" else gzip.compress
    base_url, srv_dir = served
    plain = os.urandom(200_000) * 3
    # two streams one after the other, as pbzip2 and pigz write
    body = compress(plain[:250_000]) + compress(plain[250_000:])
    (srv_dir / f"data.{kind}").write_bytes(body)
    target = tmp_path / "out" / "data.db"
    rec = Recorder()
    dl = make_downloader(str(tmp_path)).prepare(0, 1, progress=rec)
    item = {"url": f"{base_url}/data.{kind}", "path": str(target), "decompress": kind,
            "checksum": "md5:" + hashlib.md5(body).hexdigest()}   # of the bytes sent
    assert dl.process(item) == 1
    assert target.read_bytes() == plain
    assert not target.with_name("data.db.part").exists()
    assert rec.totals() == [len(body)] and rec.advanced() == len(body)


def test_process_refuses_a_stream_cut_short(served, tmp_path):
    import bz2
    base_url, srv_dir = served
    (srv_dir / "cut.bz2").write_bytes(bz2.compress(os.urandom(100_000))[:-100])
    target = tmp_path / "cut.db"
    dl = make_downloader(str(tmp_path))
    with pytest.raises(IOError, match="bz2 data ended inside a stream"):
        dl.process({"url": f"{base_url}/cut.bz2", "path": str(target), "decompress": "bz2"})
    assert not target.exists() and not target.with_name("cut.db.part").exists()


def test_decompressor_refuses_an_unknown_kind():
    from lux_pipeline.process.base.transfers import Decompressor
    with pytest.raises(ValueError, match="cannot decompress 'xz'"):
        Decompressor("xz")


# --- one file over several connections ------------------------------------------


class RangeHandler(QuietHandler):
    """Byte ranges, as nginx gives them; `broken` {first byte: times to
    hang up half way through a request that starts there}."""

    def do_GET(self):
        srv = self.server
        data, asked = srv.data, self.headers.get("Range")
        srv.asked.append((asked, self.headers.get("If-Range")))
        if srv.version != self.headers.get("If-Range", srv.version):
            asked = None
        first, last = (int(x) for x in asked[6:].split("-")) if asked else (0, len(data) - 1)
        body = data[first:last + 1]
        self.send_response(206 if asked else 200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("ETag", srv.version)
        if asked:
            self.send_header("Content-Range", f"bytes {first}-{last}/{len(data)}")
        self.end_headers()
        if last and srv.broken.get(first):
            srv.broken[first] -= 1
            body = body[:len(body) // 2] if srv.half else b""
            self.close_connection = True
        self.wfile.write(body)
        if last == 0 and srv.replaced:
            srv.version = '"2"'


@pytest.fixture
def ranged(monkeypatch):
    monkeypatch.setattr(HttpTransfer, "SPLIT_OVER", 1000)
    monkeypatch.setattr(HttpTransfer, "PIECE", 100_000)
    monkeypatch.setattr(HttpTransfer, "PAUSE", 0)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), RangeHandler)
    server.data, server.version, server.asked = os.urandom(SIZE), '"1"', []
    server.broken, server.half, server.replaced = {}, True, False
    server.url = f"http://127.0.0.1:{server.server_address[1]}/x.gz"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def split(server, tmp_path, **kw):
    rec, path = Recorder(), tmp_path / "x.gz"
    dl = make_downloader(str(tmp_path), download_connections=3).prepare(0, 1, progress=rec)
    assert dl.process({"url": server.url, "path": str(path), **kw}) == 1
    return path, rec


def test_a_big_file_comes_in_pieces(ranged, tmp_path, caplog):
    path, rec = split(ranged, tmp_path)
    assert path.read_bytes() == ranged.data and not (tmp_path / "x.gz.part").exists()
    assert rec.totals() == [SIZE] and rec.advanced() == SIZE
    pieces = ranged.asked[1:]
    assert len(pieces) == 11 and all(v == '"1"' for _, v in pieces)


@pytest.mark.parametrize("half", [True, False])
def test_a_piece_that_fails_is_taken_up_where_it_stopped(ranged, tmp_path, half, monkeypatch):
    monkeypatch.setattr(BaseDownloader, "chunk_size", 10_000)
    ranged.broken, ranged.half = {200_000: 2, 1_000_000: 1}, half
    path, rec = split(ranged, tmp_path)
    assert path.read_bytes() == ranged.data and rec.advanced() == SIZE
    assert (("bytes=250000-299999", '"1"') in ranged.asked) == half


def test_a_piece_that_never_comes_ends_it(ranged, tmp_path):
    ranged.broken, ranged.half = {200_000: 99}, False
    with pytest.raises(IOError, match="at byte 200,000 of"):
        split(ranged, tmp_path)
    assert not list(tmp_path.glob("x.gz*"))


def test_a_file_replaced_meanwhile_is_not_mixed(ranged, tmp_path):
    ranged.replaced = True
    (tmp_path / "x.gz").write_bytes(b"the last one")
    with pytest.raises(RuntimeError, match="was replaced while"):
        split(ranged, tmp_path)
    assert (tmp_path / "x.gz").read_bytes() == b"the last one"
    assert not (tmp_path / "x.gz.part").exists()


def test_one_connection_where_pieces_will_not_do(ranged, served, tmp_path, monkeypatch):
    # to be checked in order
    digest = hashlib.md5(ranged.data).hexdigest()
    assert split(ranged, tmp_path, checksum=f"md5:{digest}")[0].read_bytes() == ranged.data
    assert ranged.asked == [(None, None)]
    # small
    monkeypatch.setattr(HttpTransfer, "SPLIT_OVER", SIZE)
    split(ranged, tmp_path)
    assert [r for r, _ in ranged.asked[1:]] == ["bytes=0-0", None]
    # a server with no byte ranges
    monkeypatch.setattr(HttpTransfer, "SPLIT_OVER", 1000)
    base, srv_dir = served
    got, _ = split(SimpleNamespace(url=f"{base}/big.bin"), tmp_path)
    assert got.read_bytes() == (srv_dir / "big.bin").read_bytes()


@pytest.mark.parametrize("n", [0.5, "3", True, 9, -1])
def test_download_connections_is_a_small_number(n):
    with pytest.raises(ValueError, match="download_connections"):
        make_downloader("/d", download_connections=n).http_transfer()
