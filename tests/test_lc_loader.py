"""LC (lcsh, lcnaf): the loader merges LC's external links into the dump's
records. The links file is read as ``.nt`` or straight from the ``.zip``
``lux download`` fetches, and a missing one is a warning, not a stopped
load (lux_pipeline/sources/lc/loader.py). No network."""

import gzip
import json
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.base.downloader import BaseDownloader
from lux_pipeline.sources.lc.loader import LcLoader, links_file, open_links

LCSH = "http://id.loc.gov/authorities/subjects/"
MADS = "http://www.loc.gov/mads/rdf/v1#"
LINKS = (
    f'<{LCSH}sh1> <{MADS}hasCloseExternalAuthority> <http://www.wikidata.org/entity/Q1> .\n'
    f'<{LCSH}sh1> <{MADS}hasExactExternalAuthority> <http://id.worldcat.org/fast/9> .\n'
    f'<{LCSH}sh1> <{MADS}hasBroaderExternalAuthority> <http://www.wikidata.org/entity/Q2> .\n'
    f'<http://www.wikidata.org/entity/Q1> <{MADS}authoritativeLabel> "Q1" .\n'
)
LINKS_URL = "https://id.loc.gov/download/externallinks.nt.zip"


class Cache(dict):
    def commit(self):
        pass


def record(ident):
    return {"@id": LCSH + ident, "@graph": [{"@id": LCSH + ident, "madsrdf:authoritativeLabel": ident}]}


def setup(tmp_path, links=None):
    """A dumps directory with an lcsh dump of sh1 and sh2, and the links
    file as ``"nt"``, ``"zip"`` or none."""
    dumps = tmp_path / "dumps"
    (dumps / "lcsh").mkdir(parents=True)
    dump = dumps / "lcsh" / "subjects.madsrdf.jsonld.gz"
    with gzip.open(dump, "wt") as fh:
        for ident in ("sh1", "sh2"):
            fh.write(json.dumps(record(ident)) + "\n")
    if links == "nt":
        (dumps / "lcsh" / "external_links.nt").write_text(LINKS)
    elif links == "zip":
        with zipfile.ZipFile(dumps / "lcsh" / "external_links.nt.zip", "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("external_links.nt", LINKS)
    configs = SimpleNamespace(data_dir=str(tmp_path / "data"), dumps_dir=str(dumps))
    cfg = {"name": "lcsh", "datacache": Cache(), "dumpFilePath": str(dump), "all_configs": configs,
           "dumps_dir": "lcsh", "externalLinksPath": "lcsh/external_links.nt",
           "input_files": {"records": [{"url": LINKS_URL, "path": "external_links.nt.zip"}]}}
    return LcLoader(cfg)


def close_authorities(rec):
    return [a["@id"] for a in rec["@graph"][0].get("madsrdf:hasCloseExternalAuthority", [])]


@pytest.mark.parametrize("links", ["nt", "zip"])
def test_the_links_are_merged_from_the_nt_or_the_zip(tmp_path, links):
    ldr = setup(tmp_path, links)
    ldr.prepare(0, 1)
    assert not ldr.uses_dsl            # input_files are only the download
    ldr.load()
    cache = ldr.out_cache
    assert sorted(cache) == ["sh1", "sh2"]
    # close and exact, not broader
    assert close_authorities(cache["sh1"]) == ["http://www.wikidata.org/entity/Q1",
                                               "http://id.worldcat.org/fast/9"]
    assert close_authorities(cache["sh2"]) == []


def test_without_the_links_the_records_still_load(tmp_path, caplog):
    ldr = setup(tmp_path)
    ldr.prepare(0, 1)
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        ldr.load()
    assert sorted(ldr.out_cache) == ["sh1", "sh2"]
    assert close_authorities(ldr.out_cache["sh1"]) == []
    assert "external links file is not there" in caplog.text
    assert "lux download --source lcsh" in caplog.text


def test_where_the_file_is_looked_for(tmp_path):
    configs = SimpleNamespace(data_dir=str(tmp_path / "data"), dumps_dir=str(tmp_path / "dumps"))
    for d in ("data/lcsh", "dumps/lcsh"):
        (tmp_path / d).mkdir(parents=True)
    found, tried = links_file("lcsh/external_links.nt", configs)
    assert found is None and tried == [
        str(tmp_path / "data/lcsh/external_links.nt"), str(tmp_path / "data/lcsh/external_links.nt.zip"),
        str(tmp_path / "dumps/lcsh/external_links.nt"), str(tmp_path / "dumps/lcsh/external_links.nt.zip")]
    (tmp_path / "dumps/lcsh/external_links.nt.zip").write_bytes(b"")
    assert links_file("lcsh/external_links.nt", configs)[0] == str(tmp_path / "dumps/lcsh/external_links.nt.zip")
    # a copy in data_dir (by hand, as before) wins
    (tmp_path / "data/lcsh/external_links.nt").write_text("")
    assert links_file("lcsh/external_links.nt", configs)[0] == str(tmp_path / "data/lcsh/external_links.nt")
    absolute = tmp_path / "elsewhere.nt"
    absolute.write_text("")
    assert links_file(str(absolute), configs)[0] == str(absolute)


def test_a_zip_without_one_nt_file(tmp_path):
    path = tmp_path / "external_links.nt.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("readme.txt", "x")
    with pytest.raises(ValueError, match="should hold one .nt file"):
        open_links(str(path))


def test_records_map_without_load_having_run(tmp_path):
    # another entry point (load_export2) never reads the links
    ldr = setup(tmp_path)
    assert ldr.post_process_json(record("sh1")) == record("sh1")


def test_the_download_lands_where_the_loader_looks(tmp_path):
    dumps = tmp_path / "dumps"
    dl = BaseDownloader({"name": "lcsh", "all_configs": SimpleNamespace(dumps_dir=str(dumps)),
                         "dumps_dir": "lcsh",
                         "input_files": {"records": [{"url": LINKS_URL, "path": "external_links.nt.zip"}]}})
    [url] = dl.get_urls()
    assert url == {"url": LINKS_URL, "path": str(dumps / "lcsh" / "external_links.nt.zip")}
    configs = SimpleNamespace(data_dir=str(tmp_path / "data"), dumps_dir=str(dumps))
    (dumps / "lcsh").mkdir(parents=True)
    Path(url["path"]).write_bytes(b"")
    assert links_file("lcsh/external_links.nt", configs)[0] == url["path"]
