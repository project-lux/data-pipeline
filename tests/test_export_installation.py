"""`lux export` end to end on a real `Config` (the W00 installation: every
cache and map a filesystem store), with records seeded as the pipeline
stores them: the default export, a datacache as tabjson the sniffer
recognises, ``--used``, and an LMDB store of two sources. Not the mappers:
the installation has no marklogic results and no globals for them
(`test_phase_export` has them against stubs)."""

import gzip
import json
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from webui_fixtures import make_configs, seed_records, use_installation  # noqa: E402

from lux_pipeline import runtime  # noqa: E402
from lux_pipeline.cli.export import CommandHandler  # noqa: E402


@pytest.fixture
def installation(tmp_path, monkeypatch):
    use_installation(monkeypatch, tmp_path)
    cfgs = make_configs(tmp_path, instantiate=True)
    seeded = seed_records(cfgs)
    # the null engine's worker builds its configuration through runtime
    monkeypatch.setattr(runtime, "get_configs", lambda: cfgs)
    return cfgs, seeded, tmp_path


def export(installation, *rest, source=None, workers=1):
    cfgs, _, tmp_path = installation
    args = Namespace(command="export", source=source, max_workers=workers, engine="null",
                     no_ui=True, prefix=str(tmp_path / "run"), log="WARNING",
                     max_records=-1, my_worker=-1)
    return CommandHandler(cfgs).process(args, list(rest))


def lines(path):
    with gzip.open(path, "rt") as fh:
        return fh.read().splitlines()


def test_the_default_is_the_merged_records(installation):
    cfgs, seeded, _ = installation
    export(installation)
    got = [json.loads(line) for line in
           lines(Path(cfgs.exports_dir) / "export_merged_recordcache.jsonl.gz")]
    assert sorted(r["id"] for r in got) == sorted(s["yuid"] for s in seeded.values())


def test_a_datacache_as_tabjson_reads_back(installation):
    from lux_pipeline.process.utils import sniff
    cfgs, seeded, _ = installation
    export(installation, "--cache", "datacache", "--format", "tabjson", source="aat")
    fn = Path(cfgs.exports_dir) / "export_aat_datacache.tabjson.gz"
    assert sniff.sniff_spec(str(fn)).spec == "lines.gz/tabjson"
    ident, text = lines(fn)[0].split("\t", 1)
    assert ident == seeded["aat"]["identifier"]
    assert json.loads(text)["data"]["id"] == seeded["aat"]["uri"]


def test_used_writes_each_identifier_the_recordcache_has(installation):
    cfgs, seeded, _ = installation
    export(installation, "--cache", "datacache", "--used", "--format", "tabjson",
           source="external")
    fn = Path(cfgs.exports_dir) / "export_aat_datacache_used.tabjson.gz"
    assert [line.split("\t", 1)[0] for line in lines(fn)] == [seeded["aat"]["identifier"]]


def test_an_lmdb_store_of_two_sources(installation):
    from lux_pipeline.storage.lmdb.distribution import DistributionStore
    cfgs, seeded, _ = installation
    export(installation, "--cache", "datacache", "--format", "lmdb", source="ycba,aat")
    with DistributionStore(str(Path(cfgs.distribution_dir) / "export_datacache.lmdb")) as s:
        assert s.meta["sources"] == ["aat", "ycba"] and s.meta["keys"] == "text"
        assert s.get(f"aat:{seeded['aat']['identifier']}")["id"] == seeded["aat"]["uri"]
        assert s.get(f"ycba:{seeded['ycba']['identifier']}")["id"] == seeded["ycba"]["uri"]
