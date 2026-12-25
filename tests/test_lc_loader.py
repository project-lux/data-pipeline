"""LC (lcsh, lcnaf): the loader merges LC's external links into the dump's
records. The links file is read as ``.nt`` or straight from the ``.zip``
``lux download`` fetches, and a missing one is a warning, not a stopped
load. The dump is read by the DSL, sliced by a hash of each record's
identifier, each slice keeping only its own records' links
(lux_pipeline/sources/lc/loader.py). No network."""

import gzip
import json
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.base.downloader import BaseDownloader
from lux_pipeline.sources.lc.loader import LcLoader, line_identifier, links_file, open_links, slice_of
from cache_doubles import DictCache

LCSH = "http://id.loc.gov/authorities/subjects/"
MADS = "http://www.loc.gov/mads/rdf/v1#"
LINKS = (
    f'<{LCSH}sh1> <{MADS}hasCloseExternalAuthority> <http://www.wikidata.org/entity/Q1> .\n'
    f'<{LCSH}sh1> <{MADS}hasExactExternalAuthority> <http://id.worldcat.org/fast/9> .\n'
    f'<{LCSH}sh1> <{MADS}hasBroaderExternalAuthority> <http://www.wikidata.org/entity/Q2> .\n'
    f'<http://www.wikidata.org/entity/Q1> <{MADS}authoritativeLabel> "Q1" .\n'
    # another LC source's: not read for lcsh
    f'<http://id.loc.gov/authorities/names/sh1> <{MADS}hasCloseExternalAuthority> <http://x.org/no> .\n'
)
LINKS_URL = "https://id.loc.gov/download/externallinks.nt.zip"


class Cache(DictCache):
    def commit(self):
        pass


def record(ident, id_last=True):
    """A dump line's record; LC's end with the record's own ``@id``."""
    graph = {"@graph": [{"@id": LCSH + ident, "madsrdf:authoritativeLabel": ident}]}
    own = {"@id": "/authorities/subjects/" + ident}
    return {**graph, **own} if id_last else {**own, **graph}


def setup(tmp_path, links=None, idents=("sh1", "sh2")):
    """A dumps directory with an lcsh dump of `idents`, and the links
    file as ``"nt"``, ``"zip"`` or none."""
    dumps = tmp_path / "dumps"
    (dumps / "lcsh").mkdir(parents=True)
    dump = dumps / "lcsh" / "subjects.madsrdf.jsonld.gz"
    with gzip.open(dump, "wt") as fh:
        for n, ident in enumerate(idents):
            # every third with its id first, as the fallback reads it
            fh.write(json.dumps(record(ident, id_last=n % 3 != 2)) + "\n")
    if links == "nt":
        (dumps / "lcsh" / "external_links.nt").write_text(LINKS)
    elif links == "zip":
        with zipfile.ZipFile(dumps / "lcsh" / "external_links.nt.zip", "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("external_links.nt", LINKS)
    configs = SimpleNamespace(data_dir=str(tmp_path / "data"), dumps_dir=str(dumps))
    cfg = {"name": "lcsh", "namespace": LCSH, "datacache": Cache(), "dumpFilePath": str(dump), "all_configs": configs,
           "dumpFileType": "lines.gz/json",
           "dumps_dir": "lcsh", "externalLinksPath": "lcsh/external_links.nt",
           "input_files": {"links": [{"url": LINKS_URL, "path": "external_links.nt.zip"}]}}
    return LcLoader(cfg)


def authorities(rec, kind="Close"):
    return [a["@id"] for a in rec["@graph"][0].get(f"madsrdf:has{kind}ExternalAuthority", [])]


@pytest.mark.parametrize("links", ["nt", "zip"])
def test_the_links_are_merged_from_the_nt_or_the_zip(tmp_path, links):
    ldr = setup(tmp_path, links)
    ldr.prepare(0, 1)
    # the DSL reads the dump; the links are a download under their own key
    assert [f["path"] for f in ldr.my_files] == [ldr.config["dumpFilePath"]]
    assert ldr.process() == 2
    cache = ldr.out_cache
    assert sorted(cache) == ["sh1", "sh2"]
    # close and exact, each as what it is; not broader
    assert authorities(cache["sh1"]) == ["http://www.wikidata.org/entity/Q1"]
    assert authorities(cache["sh1"], "Exact") == ["http://id.worldcat.org/fast/9"]
    assert authorities(cache["sh2"]) == []


def test_without_the_links_the_records_still_load(tmp_path, caplog):
    ldr = setup(tmp_path)
    ldr.prepare(0, 1)
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        ldr.process()
    assert sorted(ldr.out_cache) == ["sh1", "sh2"]
    assert authorities(ldr.out_cache["sh1"]) == []
    assert "external links file is not there" in caplog.text
    assert "lux download --source lcsh" in caplog.text


def test_the_slices_share_the_records_and_each_reads_only_its_links(tmp_path):
    idents = [f"sh{n}" for n in range(1, 40)]
    ldr = setup(tmp_path, "zip", idents)
    merged = {}
    for n in range(3):
        ldr.out_cache = Cache()
        ldr.prepare(n, 3)
        ldr.read_external_links()
        # this slice's links only
        assert set(ldr.extAuths) <= {"sh1"}
        assert (slice_of("sh1", 3) == n) == ("sh1" in ldr.extAuths)
        ldr.process()
        assert all(slice_of(i, 3) == n for i in ldr.out_cache)
        assert not set(ldr.out_cache) & set(merged)
        merged.update(ldr.out_cache)
    assert sorted(merged) == sorted(idents)
    # sh1 got its links in whichever slice had it
    assert authorities(merged["sh1"]) == ["http://www.wikidata.org/entity/Q1"]
    assert authorities(merged["sh1"], "Exact") == ["http://id.worldcat.org/fast/9"]


@pytest.mark.parametrize("own", ["http://d-nb.info/gnd/1", {"@id": "http://d-nb.info/gnd/1"},
                                 [{"@id": "http://d-nb.info/gnd/1"}]])
def test_the_links_are_added_to_the_records_own(tmp_path, own):
    ldr = setup(tmp_path)
    prop = "madsrdf:hasExactExternalAuthority"
    ldr.extAuths = {"sh1": {prop: ["http://d-nb.info/gnd/1", "http://d-nb.info/gnd/2"]}}
    rec = record("sh1")
    rec["@graph"][0][prop] = own
    got = ldr.post_process_json(rec)["@graph"][0][prop]
    assert [v if isinstance(v, str) else v["@id"] for v in got] == ["http://d-nb.info/gnd/1",
                                                                    "http://d-nb.info/gnd/2"]


def test_line_identifier():
    line = json.dumps(record("sh7")).encode()
    assert line_identifier(line + b"\n") == "sh7"
    assert line_identifier(json.dumps(record("sh7", id_last=False)).encode()) is None
    assert line_identifier(b'{"a": {"@id": "x"}}') is None
    assert LcLoader.get_identifier_raw(None, line) == "sh7"


def test_a_file_given_on_the_command_line(tmp_path):
    ldr = setup(tmp_path)
    other = tmp_path / "other.jsonld.gz"
    with gzip.open(other, "wt") as fh:
        for ident in ("sh8", "sh9"):
            fh.write(json.dumps(record(ident)) + "\n")
    ldr.prepare(0, 1, path=str(other))
    assert ldr.my_files[0]["path"] == str(other)
    ldr.process()
    assert sorted(ldr.out_cache) == ["sh8", "sh9"]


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
    # another entry point (load_export) never reads the links
    ldr = setup(tmp_path)
    assert ldr.post_process_json(record("sh1")) == record("sh1")


def test_the_download_lands_where_the_loader_looks(tmp_path):
    dumps = tmp_path / "dumps"
    dl = BaseDownloader({"name": "lcsh", "all_configs": SimpleNamespace(dumps_dir=str(dumps)),
                         "dumps_dir": "lcsh",
                         "input_files": {"links": [{"url": LINKS_URL, "path": "external_links.nt.zip"}]}})
    [url] = dl.get_urls()
    assert url == {"url": LINKS_URL, "path": str(dumps / "lcsh" / "external_links.nt.zip")}
    configs = SimpleNamespace(data_dir=str(tmp_path / "data"), dumps_dir=str(dumps))
    (dumps / "lcsh").mkdir(parents=True)
    Path(url["path"]).write_bytes(b"")
    assert links_file("lcsh/external_links.nt", configs)[0] == url["path"]
