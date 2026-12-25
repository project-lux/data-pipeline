"""OrcidLoader on the loader DSL: the summaries archive (``tar.gz/other``),
or its shards when it has been split, a worker taking every N-th shard."""

import os
from types import SimpleNamespace

import pytest

from lux_pipeline.sources.orcid.loader import TOTAL_MEMBERS, OrcidLoader
from cache_doubles import DictCache
from test_orcid_download import FULL, IDS, Recorder, write_archive

WITH_DATA = [IDS[0], IDS[2], IDS[4], IDS[6]]


class Cache(DictCache):
    def commit(self):
        pass


def loader(tmp_path, my_slice=0, max_slice=1, **extra):
    dump = tmp_path / "orcid" / "orcid.tgz"
    if not dump.exists():
        dump.parent.mkdir(exist_ok=True)
        write_archive(str(dump))
    cfg = {"name": "orcid", "all_configs": SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path)),
           "dumps_dir": "orcid", "datacache": Cache(), "dumpFilePath": str(dump),
           "dumpFileType": "tar.gz/other", **extra}
    ldr = OrcidLoader(cfg)
    ldr.prepare(my_slice, max_slice, progress=Recorder())
    return ldr


def test_the_archive_is_read_when_it_has_not_been_split(tmp_path):
    ldr = loader(tmp_path)
    assert [os.path.basename(f["path"]) for f in ldr.my_files] == ["orcid.tgz"]
    assert ldr.process() == 4
    assert sorted(ldr.out_cache) == WITH_DATA
    assert ldr.out_cache[IDS[2]] == {"xml": FULL.format(id=IDS[2])}


def test_the_archives_members_are_shared_out(tmp_path):
    seen = []
    for n in range(3):
        ldr = loader(tmp_path, n, 3)
        ldr.process()
        seen.append(sorted(ldr.out_cache))
    assert sorted(i for s in seen for i in s) == WITH_DATA


def test_the_shards_are_read_in_place_of_the_archive(tmp_path):
    whole = loader(tmp_path)
    whole.process()
    whole.split(None, 3)
    seen = {}
    for n in range(3):
        ldr = loader(tmp_path, n, 3)
        assert [os.path.basename(f["path"]) for f in ldr.my_files] == \
            [f"orcid_{k:03d}.jsonl.gz" for k in range(3)]
        assert all(f["slice"] == "files" for f in ldr.my_files)
        ldr.process()
        seen[n] = dict(ldr.out_cache)
    # worker n takes shard n whole: member m is in shard m % 3
    assert [sorted(seen[n]) for n in range(3)] == [[IDS[0], IDS[6]], [IDS[4]], [IDS[2]]]
    merged = {k: v for s in seen.values() for k, v in s.items()}
    assert merged == dict(whole.out_cache)


def test_shards_and_workers_need_not_match(tmp_path):
    loader(tmp_path).split(None, 3)
    seen = []
    for n in range(2):
        ldr = loader(tmp_path, n, 2)
        ldr.process()
        seen.append(sorted(ldr.out_cache))
    # shards 0 and 2 to worker 0, shard 1 to worker 1
    assert seen == [[IDS[0], IDS[2], IDS[6]], [IDS[4]]]


def test_a_missing_shard_stops_the_load(tmp_path):
    loader(tmp_path).split(None, 3)
    os.remove(tmp_path / "orcid" / "orcid_001.jsonl.gz")
    with pytest.raises(ValueError, match="orcid shards \\[1\\] are missing"):
        loader(tmp_path)


def test_the_bar_has_a_total_when_the_record_gives_none(tmp_path):
    ldr = loader(tmp_path, 0, 2)
    assert ldr.total == TOTAL_MEMBERS
    ldr.process()
    assert [c["total"] for c in ldr.progress.calls if "total" in c] == [TOTAL_MEMBERS // 2]
    assert loader(tmp_path, totalRecords=10).total == 10


def test_lux_load_file_names_another_archive_and_its_shards(tmp_path):
    loader(tmp_path).split(None, 3)
    other = tmp_path / "other"
    other.mkdir()
    write_archive(str(other / "last_year.tgz"))
    dump = tmp_path / "orcid" / "orcid.tgz"
    ldr = OrcidLoader({"name": "orcid", "all_configs": SimpleNamespace(dumps_dir=str(tmp_path)),
                       "datacache": Cache(), "dumpFilePath": str(dump), "dumpFileType": "tar.gz/other"})
    ldr.prepare(0, 1, progress=Recorder(), path=str(other / "last_year.tgz"))
    # not this year's shards
    assert [os.path.basename(f["path"]) for f in ldr.my_files] == ["last_year.tgz"]
    assert ldr.process() == 4


def test_it_has_no_load_of_its_own():
    from lux_pipeline.process.base.loader import Loader
    assert not hasattr(OrcidLoader, "load")
