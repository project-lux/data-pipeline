"""MARC 21 files: the reader (process/utils/marc.py), the loader's ``marc``
container, and the sniffer."""

import gzip
import io
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.base.loader import Loader
from lux_pipeline.process.utils import marc
from lux_pipeline.process.utils.sniff import sniff_spec
from cache_doubles import DictCache
from marc_fixture import marc_record

BOOK = marc_record("ocm00001 ", ("007", "ta"), ("007", "cr"), ("008", "  850101s1985    "),
                   ("245", "10", "$aEmma /$cJane Austen."), ("650", " 0", "$aNovels$xEnglish"))
OTHER = marc_record("2", ("100", "1 ", "$aBrontë, Emily"), status="c")
BOOK_JSON = {
    "leader": BOOK[:24].decode(),
    "fields": [{"001": "ocm00001 "}, {"005": "20250401101421.0"}, {"007": "ta"}, {"007": "cr"},
               {"008": "  850101s1985    "},
               {"245": {"ind1": "1", "ind2": "0",
                        "subfields": [{"a": "Emma /"}, {"c": "Jane Austen."}]}},
               {"650": {"ind1": " ", "ind2": "0",
                        "subfields": [{"a": "Novels"}, {"x": "English"}]}}]}


def load(tmp_path, path, spec, cls=Loader, my_slice=0, max_slice=1, **entry):
    ldr = cls({"name": "library", "namespace": "http://example.org/", "datacache": DictCache(),
               "all_configs": SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path)),
               "input_files": {"records": [{"path": str(path), "type": spec, **entry}]}})
    ldr.prepare(my_slice, max_slice)
    ldr.process()
    return ldr.out_cache


@pytest.fixture
def files(tmp_path):
    (tmp_path / "a.mrc").write_bytes(BOOK + OTHER)
    (tmp_path / "a.mrc.gz").write_bytes(gzip.compress(BOOK + OTHER))
    with zipfile.ZipFile(tmp_path / "a.zip", "w") as zh:
        zh.writestr("a.mrc", BOOK + OTHER)
    return tmp_path


@pytest.mark.parametrize("name, spec", [("a.mrc", "marc/raw"), ("a.mrc.gz", "marc.gz/raw"),
                                        ("a.zip", "zip/marc/raw")])
def test_a_marc_file_is_loaded_as_marc_in_json(files, name, spec):
    assert sniff_spec(str(files / name)).spec == spec
    got = load(files, files / name, spec)
    assert set(got) == {"ocm00001", "2"} and got["ocm00001"] == BOOK_JSON


def test_a_worker_parses_only_its_own_records(files, monkeypatch):
    # OTHER cannot be parsed, and is worker 0's (the count starts at 1)
    broken = OTHER[:24] + b"x" * 12 + OTHER[36:]
    (files / "b.mrc").write_bytes(BOOK + broken)
    assert set(load(files, "b.mrc", "marc/raw", my_slice=1, max_slice=2)) == {"ocm00001"}
    with pytest.raises(Exception):
        load(files, "b.mrc", "marc/raw", my_slice=0, max_slice=2)


def test_a_source_may_store_something_else(files):
    class Titles(Loader):
        def post_process_marc(self, record):
            titles = [f.first("a") for f in record.all("245")]
            return {"id": f"http://example.org/t{record.identifier}", "title": titles[0]} \
                if titles else None
    assert load(files, "a.mrc", "marc/raw", cls=Titles) == {
        "tocm00001": {"id": "http://example.org/tocm00001", "title": "Emma /"}}


def test_a_field_and_a_record():
    record = marc.MarcRecord(OTHER)
    assert (record.identifier, record.status, record.value("005")) == ("2", "c", "20250401101421.0")
    assert record.value("008") == "" and record.all("245") == []
    author = record.all("100", "110")[0]
    assert author.first("a") == "Brontë, Emily" and author.first("d") == "" and author.all("ad") == [
        "Brontë, Emily"]


@pytest.mark.parametrize("raw", [b"<collection>", OTHER[:-9], b"00010"])
def test_a_file_that_is_not_marc_or_is_cut_short_raises(raw):
    with pytest.raises(ValueError):
        list(marc.records(io.BytesIO(raw)))


@pytest.mark.parametrize("between", [b"", b"\n", b"\r\n", b"\r\n\r\n\r\n"])
def test_records_may_have_line_breaks_between_them(between):
    raw = between.join([BOOK, OTHER, b""])
    assert list(marc.records(io.BytesIO(raw))) == [BOOK, OTHER]


def test_a_marc_8_record_says_what_is_wrong():
    raw = marc_record("3", ("100", "1 ", "$aBront\xe8e"), encoding="latin-1")
    with pytest.raises(ValueError, match="record 3: field 100 is not UTF-8"):
        marc.MarcRecord(raw).json()


def test_what_is_not_marc():
    assert marc.is_marc(b"\n" + BOOK)
    for head in (b"", b"12345", b'{"id": 1}', b"12345,name,22,000451,thing,45"):
        assert not marc.is_marc(head)
