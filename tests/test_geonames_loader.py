"""GeoNames: the loader reads ``allCountries`` and ``hierarchy`` as ``.txt``
or straight from the ``.zip`` files ``lux download`` fetches, and its
``input_files`` are downloads only (``reads_own_files``): it keeps its own
``load()``. No network."""

import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.base.downloader import BaseDownloader
from lux_pipeline.sources.geonames.loader import GnLoader, open_dump

NS = "https://sws.geonames.org/"
DUMP = "https://download.geonames.org/export/dump/"
INPUT_FILES = {"records": [{"url": DUMP + "allCountries.zip", "path": "allCountries.zip"},
                           {"url": DUMP + "hierarchy.zip", "path": "hierarchy.zip"}]}


class Progress:
    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)


def row(gnid, name, alts="", lat="41.3", lng="-72.9"):
    cols = [str(gnid), name, name, alts, lat, lng, "P", "PPL", "US", "", "CT", "009", "", "",
            "0", "", "10", "America/New_York", "2026-01-01"]
    return "\t".join(cols) + "\n"


ALL = row(4839366, "New Haven", "Nouveau Havre,New Haven,NH") + row(4831725, "Connecticut", lat="", lng="")
HIER = "6252001\t4831725\tADM\n4831725\t4839366\tADM\n"


def write(directory, zipped):
    directory.mkdir(parents=True, exist_ok=True)
    for name, text in (("allCountries", ALL), ("hierarchy", HIER)):
        if zipped:
            with zipfile.ZipFile(directory / f"{name}.zip", "w", zipfile.ZIP_DEFLATED) as zf:
                zf.writestr(f"{name}.txt", text)
        else:
            (directory / f"{name}.txt").write_text(text)


def loader(path, **extra):
    cfg = {"name": "geonames", "namespace": NS, "datacache": {}, "dumpFilePath": str(path),
           "all_configs": SimpleNamespace(dumps_dir=str(path.parent)), "dumps_dir": "geonames",
           "input_files": INPUT_FILES, **extra}
    ldr = GnLoader(cfg)
    ldr.prepare(0, 1, progress=Progress())
    return ldr


def loaded(ldr):
    ldr.load()
    return ldr.out_cache


@pytest.mark.parametrize("zipped", [True, False])
def test_reads_the_zips_or_the_text_files(tmp_path, zipped):
    write(tmp_path / "geonames", zipped)
    ldr = loader(tmp_path / "geonames")
    assert not ldr.uses_dsl and ldr.my_files == []
    cache = loaded(ldr)
    assert sorted(cache) == ["4831725", "4839366"]
    nh = cache["4839366"]
    assert nh["id"] == NS + "4839366" and nh["part_of"][0]["id"] == NS + "4831725"
    assert [n["content"] for n in nh["identified_by"]] == ["New Haven", "Nouveau Havre", "NH"]
    assert nh["defined_by"] == "POINT ( -72.9 41.3 )"
    assert cache["4831725"]["part_of"][0]["id"] == NS + "6252001"
    assert "defined_by" not in cache["4831725"]


def test_text_wins_over_a_zip_beside_it(tmp_path):
    d = tmp_path / "geonames"
    write(d, zipped=True)
    (d / "allCountries.txt").write_text(row(1, "Only"))
    assert sorted(loaded(loader(d))) == ["1"]


def test_without_a_hierarchy_places_have_no_parent(tmp_path, caplog):
    d = tmp_path / "geonames"
    write(d, zipped=True)
    (d / "hierarchy.zip").unlink()
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        cache = loaded(loader(d))
    assert "part_of" not in cache["4839366"]
    assert "no hierarchy.txt or hierarchy.zip" in caplog.text


def test_no_dump_says_how_to_get_one(tmp_path):
    (tmp_path / "geonames").mkdir()
    with pytest.raises(FileNotFoundError, match="lux download --source geonames"):
        loader(tmp_path / "geonames").load()


def test_lux_load_file_names_the_allcountries_file(tmp_path):
    d = tmp_path / "geonames"
    write(d, zipped=True)
    other = tmp_path / "other"
    other.mkdir()
    with zipfile.ZipFile(other / "allCountries.zip", "w") as zf:
        zf.writestr("allCountries.txt", row(7, "Elsewhere"))
    ldr = GnLoader({"name": "geonames", "namespace": NS, "datacache": {}, "dumpFilePath": str(d),
                    "input_files": INPUT_FILES})
    ldr.prepare(0, 1, progress=Progress(), path=str(other / "allCountries.zip"))
    assert not ldr.uses_dsl
    assert sorted(loaded(ldr)) == ["7"]


def test_a_zip_without_the_member(tmp_path):
    path = tmp_path / "allCountries.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("a.txt", "x")
        zf.writestr("b.txt", "y")
    with pytest.raises(ValueError, match="has no allCountries.txt"):
        open_dump(str(path))
    with zipfile.ZipFile(tmp_path / "hierarchy.zip", "w") as zf:
        zf.writestr("renamed.txt", HIER)
    with open_dump(str(tmp_path / "hierarchy.zip")) as fh:
        assert fh.read() == HIER


def test_the_downloads_land_where_the_loader_looks(tmp_path):
    dumps = tmp_path / "dumps"
    dl = BaseDownloader({"name": "geonames", "all_configs": SimpleNamespace(dumps_dir=str(dumps)),
                         "dumps_dir": "geonames", "input_files": INPUT_FILES})
    assert [(u["url"], u["path"]) for u in dl.get_urls()] == [
        (DUMP + "allCountries.zip", str(dumps / "geonames" / "allCountries.zip")),
        (DUMP + "hierarchy.zip", str(dumps / "geonames" / "hierarchy.zip"))]


def test_constructing_the_loader_opens_no_file(tmp_path, monkeypatch):
    write(tmp_path / "geonames", zipped=False)
    opened = []
    monkeypatch.setattr("builtins.open", lambda *a, **k: opened.append(a) or (_ for _ in ()).throw(AssertionError))
    GnLoader({"name": "geonames", "namespace": NS, "datacache": {},
              "dumpFilePath": str(tmp_path / "geonames")})
    assert opened == []
