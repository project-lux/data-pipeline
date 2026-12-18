"""Downloads from S3: a source's ``s3`` entries become downloads of the base
downloader, copied as ``aws s3 sync`` would (`process/base/transfers.S3Transfer`).
The bucket here is a fake boto3 client over a dict, so no network and no
credentials; boto3 itself is only needed by `make_client`."""

import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.artifacts.download import download_problems
from lux_pipeline.process.base.downloader import BaseDownloader
from lux_pipeline.process.base.transfers import S3Transfer
from lux_pipeline.progress import read_status

from test_download_task import StubConfigs, run_command, stub_runtime  # noqa: F401 (fixture)

T1 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
T2 = datetime(2026, 12, 2, 9, 30, 0, tzinfo=timezone.utc)


class Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)

    def values(self, key):
        return [c[key] for c in self.calls if key in c]


class FakeS3:
    """`get_paginator("list_objects_v2")` and `download_file` over
    ``{bucket: {key: (bytes, LastModified)}}``, two keys to a page."""

    def __init__(self, buckets, fail=None):
        self.buckets, self.fail, self.fetched = buckets, fail, []

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, Bucket, Prefix):
        keys = sorted(k for k in self.buckets[Bucket] if k.startswith(Prefix))
        for i in range(0, max(len(keys), 1), 2):
            page = [{"Key": k, "Size": len(self.buckets[Bucket][k][0]),
                     "LastModified": self.buckets[Bucket][k][1]} for k in keys[i:i + 2]]
            yield {"Contents": page} if page else {}

    def download_file(self, bucket, key, path, Callback=None):
        self.fetched.append(key)
        body = self.buckets[bucket][key][0]
        with open(path, "wb") as f:
            for i in range(0, len(body), 1000):
                f.write(body[i:i + 1000])
                if Callback:
                    Callback(len(body[i:i + 1000]))
                if self.fail == key and i:
                    raise OSError("connection reset")


def bucket():
    return {"lux": {
        "sources/aat/export_aat_datacache_0.jsonl.gz": (b"a" * 3000, T1),
        "sources/aat/export_aat_datacache_1.jsonl.gz": (b"b" * 2500, T1),
        "sources/aat/README.txt": (b"r" * 10, T1),
        "sources/aat/old/x.jsonl.gz": (b"x" * 100, T1),
        "sources/aat/": (b"", T1),
        "sources/aatx/other.gz": (b"o", T1),
        "sources/tgn/export_tgn_datacache_0.jsonl.gz": (b"t" * 50, T2),
    }}


def downloader(root, spec):
    cfg = {"name": "aat", "all_configs": SimpleNamespace(dumps_dir=str(root / "dumps")),
           "dumps_dir": "aat", "s3": spec}
    return BaseDownloader(cfg)


def files(dest):
    return sorted(str(p.relative_to(dest)) for p in Path(dest).rglob("*") if p.is_file())


# --- configuration ---------------------------------------------------------------

def test_entries_from_the_config():
    assert S3Transfer.specs({"s3": "s3://lux/sources/aat/"}) == [{"source": "s3://lux/sources/aat/"}]
    assert S3Transfer.specs({}) == []
    two = S3Transfer.specs({"s3": [{"source": "s3://a/x/"}, "s3://b/y"]})
    assert [s["source"] for s in two] == ["s3://a/x/", "s3://b/y"]
    for bad, msg in (({"path": "x"}, "needs a source"),
                     ({"source": "s3://a/", "dest": "x"}, "unknown s3 keys"),
                     ({"source": "https://a.s3.amazonaws.com/x"}, "is not an s3:// URL"),
                     ({"source": "s3:///x"}, "names no bucket"),
                     ({"source": "s3://a/", "include": "*.gz"}, "include should be a list")):
        with pytest.raises(ValueError, match=msg):
            S3Transfer.specs({"name": "s", "s3": bad})
    assert S3Transfer.split_source("s3://lux/sources/aat/") == ("lux", "sources/aat/")
    assert S3Transfer.split_source("s3://lux") == ("lux", "")


def test_downloads_from_the_config(tmp_path):
    dl = downloader(tmp_path, {"source": "s3://lux/sources/aat/", "path": "export"})
    assert dl.get_urls() == dl.get_urls("records") == [
        {"url": "s3://lux/sources/aat/", "path": str(tmp_path / "dumps" / "aat" / "export"),
         "s3": {"source": "s3://lux/sources/aat/", "path": "export"}}]
    assert dl.get_urls("export") == []
    exp = downloader(tmp_path, {"source": "s3://lux/sources/aat/", "type": "export"})
    assert [u["url"] for u in exp.get_urls("export")] == ["s3://lux/sources/aat/"]
    assert exp.get_urls("records") == []
    # no path: the source's dumps_dir itself
    assert downloader(tmp_path, "s3://lux/x/").get_urls()[0]["path"] == str(tmp_path / "dumps" / "aat") + "/"


def test_globs_match_a_name_or_its_path():
    spec = {"include": ["*.jsonl.gz"], "exclude": ["old/*"]}
    assert S3Transfer.wanted("export_aat_datacache_0.jsonl.gz", spec)
    assert not S3Transfer.wanted("README.txt", spec)
    assert not S3Transfer.wanted("old/x.jsonl.gz", spec)
    assert S3Transfer.wanted("anything", {})


# --- listing and copying ----------------------------------------------------------

def test_a_prefix_is_its_objects_below_it():
    c = FakeS3(bucket())
    rels = [r for r, *_ in S3Transfer.listing(c, "s3://lux/sources/aat/")]
    assert rels == ["README.txt", "export_aat_datacache_0.jsonl.gz",
                    "export_aat_datacache_1.jsonl.gz", "old/x.jsonl.gz"]
    # without the slash: still the directory, never aatx/
    assert [r for r, *_ in S3Transfer.listing(c, "s3://lux/sources/aat")] == rels
    # one object, by its name
    [(rel, key, size, mtime)] = S3Transfer.listing(c, "s3://lux/sources/tgn/export_tgn_datacache_0.jsonl.gz")
    assert (rel, key, size, mtime) == ("export_tgn_datacache_0.jsonl.gz",
                                       "sources/tgn/export_tgn_datacache_0.jsonl.gz", 50, T2.timestamp())


def test_a_copy_fills_the_bar_and_a_second_run_fetches_nothing(tmp_path):
    c = FakeS3(bucket())
    spec = {"source": "s3://lux/sources/aat/", "include": ["*.jsonl.gz"], "exclude": ["old/*"]}
    dest = tmp_path / "aat"
    bar = Recorder()
    assert S3Transfer(c).download(spec, str(dest), bar, "aat/aat") == (2, 5500)
    assert files(dest) == ["export_aat_datacache_0.jsonl.gz", "export_aat_datacache_1.jsonl.gz"]
    assert bar.values("total") == [5500] and sum(bar.values("advance")) == 5500
    # the object's time is the file's, as aws s3 sync leaves it
    assert int(os.stat(dest / "export_aat_datacache_0.jsonl.gz").st_mtime) == int(T1.timestamp())

    c.fetched, bar = [], Recorder()
    assert S3Transfer(c).download(spec, str(dest), bar, "aat/aat") == (0, 0)
    assert c.fetched == [] and bar.values("description") == ["aat/aat (up to date)"]

    # a changed object, by time or size, is fetched again
    c.buckets["lux"]["sources/aat/export_aat_datacache_1.jsonl.gz"] = (b"b" * 2500, T2)
    c.buckets["lux"]["sources/aat/export_aat_datacache_0.jsonl.gz"] = (b"A" * 3001, T1)
    assert S3Transfer(c).download(spec, str(dest), Recorder(), "aat/aat") == (2, 5501)
    # --no-overwrite keeps what is there
    c.buckets["lux"]["sources/aat/export_aat_datacache_1.jsonl.gz"] = (b"c" * 10, T1)
    c.fetched = []
    assert S3Transfer(c).download(spec, str(dest), Recorder(), "aat/aat", overwrite=False) == (0, 0)
    assert (dest / "export_aat_datacache_1.jsonl.gz").read_bytes() == b"b" * 2500


def test_delete_removes_only_what_the_globs_take(tmp_path):
    c = FakeS3(bucket())
    dest = tmp_path / "aat"
    dest.mkdir()
    (dest / "export_aat_datacache_7.jsonl.gz").write_bytes(b"gone")
    (dest / "notes.txt").write_bytes(b"mine")
    spec = {"source": "s3://lux/sources/aat/", "include": ["*.jsonl.gz"], "exclude": ["old/*"]}
    S3Transfer(c).download(spec, str(dest), Recorder(), "aat")
    assert "export_aat_datacache_7.jsonl.gz" in files(dest)
    S3Transfer(c).download({**spec, "delete": True}, str(dest), Recorder(), "aat")
    assert files(dest) == ["export_aat_datacache_0.jsonl.gz", "export_aat_datacache_1.jsonl.gz",
                           "notes.txt"]


def test_a_failed_file_leaves_no_part(tmp_path):
    c = FakeS3(bucket(), fail="sources/aat/export_aat_datacache_1.jsonl.gz")
    dest = tmp_path / "aat"
    with pytest.raises(OSError, match="connection reset"):
        S3Transfer(c).download({"source": "s3://lux/sources/aat/", "include": ["export_*"]}, str(dest),
                               Recorder(), "aat")
    # the first arrived whole; the second is neither there nor half there
    assert files(dest) == ["export_aat_datacache_0.jsonl.gz"]


def test_an_empty_prefix_warns(tmp_path, caplog):
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        assert S3Transfer(FakeS3(bucket())).download({"source": "s3://lux/nothing/"},
                                                     str(tmp_path / "d"), Recorder(), "x") == (0, 0)
    assert "has no object the entry takes" in caplog.text


def test_without_boto3_it_says_how_to_install(monkeypatch):
    monkeypatch.setitem(sys.modules, "boto3", None)
    with pytest.raises(RuntimeError, match=r"pip install -e '\.\[s3\]'"):
        S3Transfer.make_client({"source": "s3://lux/"})


def test_unsigned_when_asked_or_without_credentials(monkeypatch):
    boto3 = pytest.importorskip("boto3")
    from botocore import UNSIGNED
    made = {}

    class Session:
        def __init__(self, creds):
            self.creds = creds

        def get_credentials(self):
            return self.creds

        def client(self, name, region_name=None, config=None):
            made.update(name=name, region=region_name,
                        unsigned=config is not None and config.signature_version is UNSIGNED)

    monkeypatch.setattr(boto3.session, "Session", lambda profile_name=None: Session(None))
    S3Transfer.make_client({"source": "s3://lux/", "region": "us-east-1"})
    assert made == {"name": "s3", "region": "us-east-1", "unsigned": True}
    monkeypatch.setattr(boto3.session, "Session", lambda profile_name=None: Session(object()))
    S3Transfer.make_client({"source": "s3://lux/"})
    assert made["unsigned"] is False
    S3Transfer.make_client({"source": "s3://lux/", "unsigned": True})
    assert made["unsigned"] is True


# --- through lux download -----------------------------------------------------------

def test_lux_download_reports_the_transfer_in_the_status_file(tmp_path, stub_runtime, monkeypatch):  # noqa: F811 (fixture)
    c = FakeS3(bucket())
    monkeypatch.setattr(S3Transfer, "make_client", staticmethod(lambda spec, writing=False, profile=None: c))
    dl = downloader(tmp_path, {"source": "s3://lux/sources/aat/", "include": ["export_*"]})
    cfgs = stub_runtime(StubConfigs(aat=dl))
    m = run_command(cfgs, [], tmp_path, source="aat", workers=1)
    assert m.summary() == {"downloaded": 1, "kept": 0, "failed": 0}
    status = read_status(str(tmp_path / "download" / "w0.status"))
    assert (status["completed"], status["total"]) == (5500, 5500)
    assert files(tmp_path / "dumps" / "aat") == ["export_aat_datacache_0.jsonl.gz",
                                                 "export_aat_datacache_1.jsonl.gz"]
    # a second run: nothing new
    m = run_command(cfgs, [], tmp_path, source="aat", workers=1)
    assert m.summary() == {"downloaded": 0, "kept": 1, "failed": 0}


def test_an_artifact_refuses_s3():
    problems = download_problems({"s3": "s3://lux/x/", "files": ["x"]})
    assert any(p.startswith("s3 is not supported for an artifact yet") for p in problems)
