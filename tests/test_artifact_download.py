"""Downloaded artifacts (docs/artifacts.md, "Downloaded or generated"): a
record with a source's download keys and no generatorClass gets
`Download`, which fetches with the source downloader (checksum, ``.part``,
a splash-page `downloaderClass`) into `ArtifactCache.make`'s temporary
directory; the files, manifest, row counts and shrink check are an
artifact's. Served by a local HTTP server; no other network."""

import gzip
import hashlib
import http.server
import json
import os
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import config_store
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.base import ArtifactError, file_rows
from lux_pipeline.artifacts.download import GENERATOR, download_problems, is_download
from webui_fixtures import make_configs, make_installation

NT = "".join(f"<http://example.org/{n}> <http://example.org/p> \"{n}\" .\n" for n in range(10))


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())


@pytest.fixture
def served(tmp_path):
    """``(directory, base URL)``: files put in the directory are served."""
    root = tmp_path / "served"
    root.mkdir()

    class Quiet(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **kw):
            super().__init__(*a, directory=str(root), **kw)

        def log_message(self, *a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Quiet)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield root, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def download_record(url, name="macs", files=("macs.nt",), **extra):
    return {"name": name, "type": "artifact", "files": list(files),
            "input_files": {"records": [{"url": url, "path": files[0]}]},
            "maxAgeDays": 365, **extra}


def configs(tmp_path, *records):
    root = make_installation(tmp_path / "inst")
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return make_configs(root)


def test_a_download_is_made_like_any_artifact(tmp_path, served):
    root, base = served
    (root / "macs.nt").write_text(NT)
    sha = hashlib.sha256(NT.encode()).hexdigest()
    rec = download_record(f"{base}/macs.nt")
    rec["input_files"]["records"][0]["checksum"] = f"sha256:{sha}"
    cfgs = configs(tmp_path, rec)
    assert config_store.artifact_problems("macs", cfgs.artifacts["macs"], cfgs) == []
    entry = cfgs.artifacts_cache.make("macs")
    assert entry["generator"] == GENERATOR
    assert entry["files"][0]["rows"] == 10
    assert Path(cfgs.artifacts_dir, "macs.nt").read_text() == NT
    assert cfgs.artifacts_cache.stale("macs") is None
    assert [p.name for p in Path(cfgs.artifacts_dir).iterdir()
            if p.name.startswith(".tmp-")] == []


def test_a_checksum_that_does_not_match_publishes_nothing(tmp_path, served):
    root, base = served
    (root / "macs.nt").write_text(NT)
    rec = download_record(f"{base}/macs.nt")
    rec["input_files"]["records"][0]["checksum"] = "md5:" + "0" * 32
    cfgs = configs(tmp_path, rec)
    with pytest.raises(IOError, match="md5 checksum mismatch"):
        cfgs.artifacts_cache.make("macs")
    assert cfgs.artifacts_cache.entries() == {}
    assert not os.path.exists(os.path.join(cfgs.artifacts_dir, "macs.nt"))


def test_a_missing_file_publishes_nothing(tmp_path, served):
    _, base = served
    cfgs = configs(tmp_path, download_record(f"{base}/gone.nt"))
    with pytest.raises(Exception, match="404"):
        cfgs.artifacts_cache.make("macs")
    assert cfgs.artifacts_cache.entries() == {}


def test_a_download_that_shrinks_is_refused(tmp_path, served):
    root, base = served
    (root / "macs.nt").write_text(NT)
    cfgs = configs(tmp_path, download_record(f"{base}/macs.nt"))
    cfgs.artifacts_cache.make("macs")
    (root / "macs.nt").write_text(NT.splitlines(keepends=True)[0])
    with pytest.raises(ArtifactError, match="has 1 rows, down from 10"):
        cfgs.artifacts_cache.make("macs")
    assert Path(cfgs.artifacts_dir, "macs.nt").read_text() == NT


def test_remote_dump_file_and_a_subdirectory(tmp_path, served):
    root, base = served
    (root / "links.nt").write_text(NT)
    rec = {"name": "lcsh_links", "type": "artifact", "files": ["lcsh/external_links.nt"],
           "remoteDumpFile": f"{base}/links.nt", "dumpFilePath": "lcsh/external_links.nt"}
    cfgs = configs(tmp_path, rec)
    assert config_store.artifact_problems("lcsh_links", rec, cfgs) == []
    cfgs.artifacts_cache.make("lcsh_links")
    assert cfgs.artifact_path("lcsh_links") == \
        os.path.join(cfgs.artifacts_dir, "lcsh", "external_links.nt")


def test_a_splash_page_downloader(tmp_path, served):
    root, base = served
    (root / "real.nt").write_text(NT)
    (root / "splash.json").write_text(json.dumps({"url": f"{base}/real.nt"}))
    rec = {"name": "macs", "type": "artifact", "files": ["macs.nt"],
           "downloaderClass": "artifact_fixtures.SplashDownloader",
           "splash": f"{base}/splash.json"}
    cfgs = configs(tmp_path, rec)
    cfgs.artifacts_cache.make("macs")
    assert Path(cfgs.artifacts_dir, "macs.nt").read_text() == NT


def test_download_problems():
    url = "https://example.org/a.csv"
    assert download_problems(download_record(url, files=["a.csv"])) == []
    # the path defaults to the URL's file name
    rec = {"files": ["a.csv"], "input_files": {"x": [{"url": url}]}}
    assert download_problems(rec) == []
    assert download_problems({"files": ["b.csv"], "input_files": {"x": [{"url": url}]}}) == [
        "a.csv is downloaded but is not one of files",
        "b.csv is one of files but nothing downloads it"]
    assert download_problems({"files": ["a"], "remoteDumpFile": url}) == [
        "remoteDumpFile needs a dumpFilePath, one of files"]
    assert "rsync is not supported" in download_problems({"files": ["a"], "rsync": "h::m/"})[0]
    assert download_problems({"files": ["a"], "input_files": {"x": [{"path": "a"}]}}) == [
        "input_files.x: an entry without a url downloads nothing"]
    assert is_download({"remoteDumpFile": url}) and not is_download({"generatorClass": "x"})


def test_record_checks_for_downloads(tmp_path):
    cfgs = configs(tmp_path)
    rec = {"name": "x", "type": "artifact", "files": ["x.csv"]}
    assert config_store.artifact_problems("x", rec, cfgs) == [
        "generatorClass is missing, and there is nothing to download (input_files, "
        "remoteDumpFile or downloaderClass): nothing makes it"]
    both = download_record("https://example.org/x.csv", name="x", files=["x.csv"],
                           generatorClass="artifact_fixtures.Lines", rows=1)
    assert config_store.artifact_problems("x", both, cfgs)[0].startswith(
        "warning: both a generatorClass and something to download")
    rsync = {"name": "x", "type": "artifact", "files": ["x.csv"], "rsync": "host::m/x.csv"}
    assert any("rsync is not supported" in p
               for p in config_store.artifact_problems("x", rsync, cfgs))
    with pytest.raises(ArtifactError, match="rsync is not supported"):
        configs(tmp_path / "b", rsync).artifacts_cache.make("x")


def test_lux_config_check_knows_the_download_keys(tmp_path, monkeypatch, capsys):
    from lux_pipeline.cli import _entry as entry
    from webui_fixtures import use_installation
    rec = download_record("https://example.org/macs.nt")
    rec["input_files"]["records"][0]["checksum"] = "md5:" + "0" * 32
    root = make_installation(tmp_path)
    (root / "config_cache" / "macs.json").write_text(json.dumps(rec))
    use_installation(monkeypatch, root)
    assert entry.run(["config", "check"]) == 0
    assert "0 error(s), 0 warning(s)" in capsys.readouterr().out


def test_file_rows(tmp_path):
    p = tmp_path / "a.nt"
    p.write_text(NT)
    assert file_rows(p) == 10
    g = tmp_path / "a.csv.gz"
    with gzip.open(g, "wt") as fh:
        fh.write("h\n1\n2\n")
    assert file_rows(g) == 3
    j = tmp_path / "a.json"
    j.write_text(json.dumps({"a": 1, "b": 2}))
    assert file_rows(j) == 2
    j.write_text("not json")
    assert file_rows(j) is None
    assert file_rows(tmp_path / "a.zip") is None
