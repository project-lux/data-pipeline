"""ViafLoader: the clusters into the datacache and their links as the
identifier index's rows (docs/artifacts.md, "Read the big files once"),
which the index artifact viaf.reconcile_id is merged from.

It opened the dump "rt" and then called ``.decode("utf-8")`` on each str
line, so it failed on the first; and it skipped the DNB and BnF links as
"processed via @nsid above" with no @nsid handling, so the index had no
``dnb:`` / ``bnf:`` keys. Past the first line, a redirect record and a
work cluster linked to Wikidata crashed it too.
"""

import gzip
import os

import pytest
from types import SimpleNamespace

from lux_pipeline.artifacts.indexes import load_rows
from lux_pipeline.storage.lmdb.index import open_index
from lux_pipeline.sources.oclc.loader import ViafLoader, index_key
from lux_pipeline.sources.oclc.mapper import ViafMapper
from lux_pipeline.sources.oclc.reconciler import ViafReconciler
from cache_doubles import DictCache

NS = 'xmlns:ns1="http://viaf.org/viaf/terms#"'
PERSON = (f'<ns1:VIAFCluster {NS}><ns1:viafID>102333412</ns1:viafID>'
          '<ns1:nameType>Personal</ns1:nameType><ns1:sources>'
          '<ns1:source nsid="http://d-nb.info/gnd/118540238">DNB|118540238X</ns1:source>'
          '<ns1:source nsid="http://catalogue.bnf.fr/ark:/12148/cb11904052q">BNF|11904052</ns1:source>'
          '<ns1:source nsid="n79021164">LC|n  79021164</ns1:source>'
          '<ns1:source nsid="Q5879">WKP|Q5879</ns1:source>'
          '</ns1:sources></ns1:VIAFCluster>')
REDIRECT = f'<ns1:redirect {NS}><ns1:directto>102333412</ns1:directto></ns1:redirect>'
WORK = (f'<ns1:VIAFCluster {NS}><ns1:viafID>777</ns1:viafID>'
        '<ns1:nameType>UniformTitleWork</ns1:nameType><ns1:sources>'
        '<ns1:source nsid="Q1">WKP|Q1</ns1:source></ns1:sources></ns1:VIAFCluster>')


class Cache(DictCache):
    def commit(self):
        pass

    def iter_keys(self):
        return iter(list(self))


def wikidata(cls="Person", held=("Q5879",)):
    """The wikidata source: its datacache holding `held`, its mapper's
    get_reference answering `cls` for an item held (as the acquirer, with
    the fetcher off, answers None for one that is not), its fetcher on."""
    cache = Cache({q: {} for q in held})
    fetcher = SimpleNamespace(enabled=True, asked=[])

    def get_reference(q):
        fetcher.asked.append((q, fetcher.enabled))
        return SimpleNamespace(type=cls) if q in cache else None
    return {"name": "wikidata", "datacache": cache, "fetcher": fetcher,
            "mapper": SimpleNamespace(get_reference=get_reference)}


def mapper(external):
    m = object.__new__(ViafMapper)
    m.nss = {"viaf": "http://viaf.org/viaf/terms#"}
    m.nameTypeMap = {"Personal": SimpleNamespace(__name__="Person")}
    m.viaf_prefixes = {"WKP": "", "LC": "", "LCSH": "", "DNB": "", "FAST": ""}
    m.configs = SimpleNamespace(external=external)
    return m


def make_loader(tmp_path, external):
    dump = tmp_path / "viaf-clusters.xml.gz"
    with gzip.open(dump, "wt") as fh:
        for what, xml in [("102333412", PERSON), ("999", REDIRECT), ("777", WORK)]:
            fh.write(f"{what}\t{xml}\n")
    cfgs = SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path), external=external,
                           artifacts_cache=SimpleNamespace(lmdb_directory=str(tmp_path / "idx")))
    return ViafLoader({"mapper": mapper(external), "name": "viaf", "all_configs": cfgs,
                       "datacache": Cache(), "dumpFilePath": str(dump),
                       "dumpFileType": "lines.gz/tabtext", "indexes": {"reconcile_id": {}}})


def load(tmp_path, wd=None):
    loader = make_loader(tmp_path, {"wikidata": wd or wikidata()})
    loader.check("records")
    loader.prepare(0, 1)
    assert loader.total == 14000000
    loader.process()
    found = load_rows(loader.config["all_configs"], "viaf", "reconcile_id").latest()
    rows = [(k.decode(), r.decode()) for name in sorted(os.listdir(found.directory))
            if name.endswith(".run") for k, r, _t in found.runs.read(os.path.join(found.directory, name))]
    return loader, found, rows


def test_every_line_is_stored_and_the_links_written(tmp_path):
    loader, found, rows = load(tmp_path)
    assert set(loader.out_cache) == {"102333412", "999", "777"}
    # the cluster's line as it is in the dump, its end included
    assert loader.out_cache["999"] == {"xml": REDIRECT + "\n"}
    assert rows == [("bnf:cb11904052q", "102333412"), ("dnb:118540238", "102333412"),
                    ("lcnaf:n79021164", "102333412"), ("wikidata:Q5879", "102333412")]
    assert found.slices == 1 and found.record["index"] == "reconcile_id"


def test_index_keys():
    assert index_key("LC", "n  79021164") == "lcnaf:n79021164"
    assert index_key("LC", "sh85000001") == "lcsh:sh85000001"
    assert index_key("JPG", "500115493") == "ulan:500115493"
    assert index_key("ULAN", "500115493") is None       # VIAF's JPG is ULAN's code
    assert index_key("WKP", "") is None


def test_the_index_has_dnb_and_bnf_keys_the_reconciler_finds(tmp_path, monkeypatch):
    _, found, _ = load(tmp_path)
    result = found.merge(str(tmp_path / "viaf.reconcile_id.lmdb"), 2**20)
    assert result["entries"] == 4
    idx = open_index(str(tmp_path / "viaf.reconcile_id.lmdb"))
    index = dict(idx.items())
    idx.close()
    assert index == {"dnb:118540238": "102333412", "bnf:cb11904052q": "102333412",
                     "lcnaf:n79021164": "102333412", "wikidata:Q5879": "102333412"}

    # the real ViafReconciler, its namespace table included; only the
    # LMDB setup of its base is skipped
    from lux_pipeline.process.base.reconciler import LmdbReconciler
    monkeypatch.setattr(LmdbReconciler, "__init__", lambda self, config: None)
    r = ViafReconciler({})
    r.config, r.namespace, r.name_index, r.debug = {"name": "viaf"}, "http://viaf.org/viaf/", None, False
    r.id_index = index
    for uri in ["https://data.bnf.fr/ark:/12148/cb11904052q", "https://d-nb.info/gnd/118540238"]:
        rec = {"data": {"id": "x", "type": "Person", "equivalent": [{"id": uri}]}}
        assert r.reconcile(rec) == "http://viaf.org/viaf/102333412"


def test_the_mapper_reads_the_same_nsid_links():
    m = mapper({})
    assert m.nsid_equivalents(m.parse_xml(PERSON)) == [
        "http://d-nb.info/gnd/118540238", "https://data.bnf.fr/ark:/12148/cb11904052q"]


# --- the wikidata datacache is an input of the load (BUG24, option b) --------

def test_a_load_is_refused_while_the_wikidata_datacache_is_empty(tmp_path):
    loader = make_loader(tmp_path, {"wikidata": wikidata(held=())})
    with pytest.raises(ValueError, match=r"wikidata datacache is empty.*lux load --source wikidata"):
        loader.check("records")


def test_a_load_is_refused_without_a_wikidata_source(tmp_path):
    with pytest.raises(ValueError, match="no wikidata source"):
        make_loader(tmp_path, {}).check("records")


def test_an_export_load_is_not_refused(tmp_path):
    make_loader(tmp_path, {"wikidata": wikidata(held=())}).check("export")


def test_the_wikidata_items_are_read_with_the_fetcher_off_and_it_is_on_again_after(tmp_path):
    wd = wikidata()
    load(tmp_path, wd)
    assert wd["fetcher"].asked == [("Q5879", False), ("Q1", False)]
    assert wd["fetcher"].enabled is True


@pytest.mark.parametrize("wd", [wikidata(cls="Group"), wikidata(held=("Q42",))])
def test_a_wikidata_item_of_another_class_or_not_held_is_not_indexed(tmp_path, wd):
    _, _, rows = load(tmp_path, wd)
    assert [k for k, _ in rows if k.startswith("wikidata:")] == []


@pytest.mark.parametrize("clear", [True, False])
def test_a_load_with_wikidata_in_the_same_run_is_refused(tmp_path, clear):
    # its datacache is loaded, but this run would clear or reload it while
    # VIAF's workers read it (--source wikidata,viaf --clear, --source all)
    loader = make_loader(tmp_path, {"wikidata": wikidata()})
    with pytest.raises(ValueError) as err:
        loader.check("records", sources=("ror", "wikidata", "viaf"), clear=clear)
    msg = str(err.value)
    assert "wikidata is loaded in the same run" in msg
    assert ("--clear empties it first" in msg) is clear
    assert "lux load --source wikidata" in msg and "lux load --source ror,viaf" in msg


def test_a_load_without_wikidata_in_the_run_and_its_datacache_loaded_passes(tmp_path):
    make_loader(tmp_path, {"wikidata": wikidata()}).check(
        "records", sources=("ror", "viaf"), clear=True)


# --- BUG47: the record's totalRecords wins --------------------------------------

def test_the_records_total_wins_over_the_default(tmp_path):
    cfg = {"name": "viaf", "datacache": Cache()}
    assert ViafLoader({**cfg, "totalRecords": 15000000}).total == 15000000
    assert ViafLoader(cfg).total == ViafLoader.DEFAULT_TOTAL == 14000000
