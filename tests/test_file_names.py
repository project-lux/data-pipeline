"""The file names the loader and the sniffer both judge (process/utils/io):
which are never records, which are JSON, what is compressed. The two used
to keep their own tables, so the sniffer could place a file the loader
then skipped, or the reverse."""

import json
import os
import zipfile

import pytest

from lux_pipeline.process.base.loader import Loader, name_extension
from lux_pipeline.process.utils import sniff
from lux_pipeline.process.utils.io import is_ignored_name, strip_compression

IGNORED = [
    ".DS_Store", "._a.json", ".gitkeep", ".listing", ".hidden.json",
    "objects/.DS_Store", "objects/._a.json", ".~tmp~/a.json", "a/.cache/b.json",
    "__MACOSX/._a.json", "__MACOSX/objects/a.json", "x/__MACOSX/a.json", "__MACOSX",
    "Thumbs.db", "objects/desktop.ini",
]
RECORDS = [
    "a.json", "objects/a.json", "./objects/a.json", "../a.json", "a.ndjson",
    "dir.with.dots/a.json", "MACOSX/a.json", "a", "Thumbs.db.json", "sub\\a.json",
]


@pytest.mark.parametrize("name", IGNORED)
def test_never_a_record(name):
    assert is_ignored_name(name)


@pytest.mark.parametrize("name", RECORDS)
def test_may_be_a_record(name):
    assert not is_ignored_name(name)


@pytest.mark.parametrize("name,expected", [
    ("a.json.gz", ("a.json", "gz")),
    ("a.json.GZ", ("a.json", "gz")),
    ("a.json.bz2", ("a.json", "bz2")),
    ("a.json.z", ("a.json", "z")),
    ("records.tgz", ("records.tar", "gz")),
    ("a.json", ("a.json", None)),
    (".gz", (".gz", None)),
])
def test_strip_compression(name, expected):
    assert strip_compression(name) == expected


def test_strip_compression_can_keep_to_the_case():
    assert strip_compression("A.JSON.GZ", ignore_case=False) == ("A.JSON.GZ", None)
    assert strip_compression("A.JSON.gz", ignore_case=False) == ("A.JSON", "gz")


@pytest.mark.parametrize("name", ["a.json", "a.jsonl", "a.ndjson", "a.jsonc", "a.jsonld",
                                  "a.ndjson.gz", "a.json.z", "a"])
def test_json_names_for_both(name):
    loader = Loader.__new__(Loader)
    assert loader.json_name(name)
    assert sniff.ArchiveSniffer.wanted(name)


@pytest.mark.parametrize("name", ["a.csv", "README.txt", "records.tgz"])
def test_not_json_for_either(name):
    assert not Loader.__new__(Loader).json_name(name)
    assert not sniff.ArchiveSniffer.wanted(name)


def test_a_tgz_name_is_a_tar():
    assert name_extension("records.tgz") == ".tar"


def test_the_sniffer_and_the_loader_leave_out_the_same_names(tmp_path):
    from test_loader_dsl import load

    z = tmp_path / "mixed.zip"
    with zipfile.ZipFile(z, "w") as zh:
        zh.writestr("objects/a.json", json.dumps({"id": "a"}))
        zh.writestr("objects/b.ndjson", json.dumps({"id": "b"}))
        for name in IGNORED:
            if not name.endswith(("__MACOSX", "/")) and "\\" not in name:
                zh.writestr(name, b"\x00junk")
    found = sniff.sniff_spec(str(z))
    assert found.placed, found.reason
    ldr, _ = load(z, "zip/json")
    assert sorted(ldr.out_cache) == ["a", "b"]

    d = tmp_path / "dir"
    (d / ".cache").mkdir(parents=True)
    (d / "a.json").write_text(json.dumps({"id": "a"}))
    (d / ".gitkeep").write_text("")
    (d / "Thumbs.db").write_bytes(b"\x00junk")
    (d / ".cache" / "b.json").write_text(json.dumps({"id": "b"}))
    for typ in ("dir/json", "dirs/json"):
        ldr, _ = load(d, typ)
        assert list(ldr.out_cache) == ["a"], typ
    files, subdirs = sniff.DirectorySniffer.listing(str(d))
    assert [os.path.basename(f) for f in files] == ["a.json"] and subdirs == []
