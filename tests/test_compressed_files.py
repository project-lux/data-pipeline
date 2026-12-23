"""Files opened and counted through their compression, and the include
and exclude globs (process/utils/io). The loader, the sniffer, the
artifacts and the backups each had their own gz/bz2/z switch, and the
uploader, the S3 download and the loader their own globs."""

import bz2
import gzip
import io
import zlib

import pytest

from lux_pipeline.process.utils.io import (compression_of, count_file_lines, count_lines,
                                          matches_any, open_compressed, open_maybe_compressed,
                                          wanted)

TEXT = "one é\ntwo\nthree\n"
DATA = TEXT.encode("utf-8")


@pytest.fixture
def files(tmp_path):
    out = {}
    for name, data in (("a.txt", DATA), ("a.txt.gz", gzip.compress(DATA)),
                       ("a.txt.bz2", bz2.compress(DATA)), ("a.txt.z", zlib.compress(DATA)),
                       ("A.TXT.GZ", gzip.compress(DATA)), ("a.tgz", gzip.compress(DATA))):
        (tmp_path / name).write_bytes(data)
        out[name] = tmp_path / name
    return out


@pytest.mark.parametrize("name, comp", [("a.txt", None), ("a.txt.gz", "gz"), ("a.txt.bz2", "bz2"),
                                        ("a.txt.z", "z")])
def test_each_compression_opens_as_bytes_and_as_text(files, name, comp):
    with open_compressed(files[name], comp) as fh:
        assert fh.read() == DATA
    with open_compressed(files[name], comp, "rt", encoding="utf-8") as fh:
        assert fh.read() == TEXT
    # an open binary file is read through its compression too
    with open(files[name], "rb") as raw, open_compressed(raw, comp) as fh:
        assert fh.read() == DATA
    assert count_file_lines(files[name], comp) == 3


def test_the_name_says_which(files):
    assert [compression_of(n) for n in files] == [None, "gz", "bz2", "z", "gz", "gz"]
    for name in files:
        with open_maybe_compressed(files[name], "rt", encoding="utf-8") as fh:
            assert fh.read() == TEXT


def test_an_unknown_compression_is_refused(files):
    with pytest.raises(ValueError, match="xz"):
        open_compressed(files["a.txt"], "xz")


def test_an_open_file_with_no_compression_is_itself():
    fh = io.BytesIO(DATA)
    assert open_compressed(fh, None) is fh


def test_count_lines_of_an_open_file(files):
    with open(files["a.txt"], "rb") as fh:
        assert count_lines(fh) == 3 and fh.read() == DATA
        assert count_lines(fh, limit=4) == -1
    # a compressed stream would be read whole to find its end: not counted
    with gzip.open(files["a.txt.gz"]) as fh:
        assert count_lines(fh) == -1 and fh.read() == DATA
    with bz2.open(files["a.txt.bz2"]) as fh:
        assert count_lines(fh) == -1


def test_globs_match_the_name_or_the_path():
    assert matches_any("dir/a.nt.gz", ["*.nt.gz"]) and matches_any("dir/a.nt.gz", ["dir/*"])
    assert not matches_any("dir/a.nt.gz", ["other/*", "*.json"])
    # case and all, on every platform
    assert not matches_any("A.NT.GZ", ["*.nt.gz"])


def test_include_then_exclude():
    assert wanted("a/b.nt") and wanted("a/b.nt", [], [])
    assert wanted("a/b.nt", ["*.nt"]) and not wanted("a/b.json", ["*.nt"])
    assert not wanted("a/b.nt", ["*.nt"], ["a/*"]) and not wanted("a/b.nt", None, ["b.*"])
