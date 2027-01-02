"""NDL's weekly files (`sources/japan/harvester.py`): which are read, what
is applied and in what order. No network: the session is a stub."""

import datetime
import io
import logging
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.sources.japan.harvester import JapanHarvester, JapanProtocol
from lux_pipeline.storage.cache.filesystem import FsCache
from marc_fixture import marc_record
from test_japan import NA
from test_wikidata_harvest import Configs

SITE = "https://www.ndl.go.jp/file/data/data_service/jnb_product/"


def person(ident, day, status="c", name="見本, 花子"):
    return marc_record(ident, ("100", "1 ", f"$a{name}"), status=status,
                       when=f"202612{day:02d}090000.0")


class Site:
    def __init__(self):
        self.weeks, self.asked, self.headers = {}, [], {}

    def get(self, url, timeout=None, **kw):
        self.asked.append(url.rsplit("/", 1)[-1])
        if url == JapanProtocol.PAGE:
            text = "".join(f'<a href="/file/data/data_service/jnb_product/jma{n}.zip">x</a>'
                           for n in self.weeks) + '<a href="/x/jnb202648.zip">other</a>'
            return SimpleNamespace(text=text, raise_for_status=lambda: None)
        number = url[len(SITE):][3:-4]
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w") as zh:
            zh.writestr(f"jma{number}.dat", b"".join(self.weeks[number]))
            zh.writestr(f"jma{number}_confirmation.txt", "text")

        def check():
            if self.weeks[number] is BROKEN:
                raise OSError("503")
        return SimpleNamespace(content=out.getvalue(), raise_for_status=check)


BROKEN = [b""]


@pytest.fixture
def cfg(tmp_path):
    cfgs = Configs(tmp_path)
    cfg = {"name": "japan", "type": "external", "all_configs": cfgs, "namespace": NA}
    for name in ("datacache", "recordcache"):
        cfg[name] = FsCache({"name": f"ja_{name}", "base_dir": str(tmp_path), "tabletype": name,
                             "all_configs": cfgs})
    cfg["harvester"] = JapanHarvester(cfg)
    cfg["harvester"].protocol.session = Site()
    cfgs.external["japan"] = cfg
    return cfg


def hold(cfg, ident, day):
    cfg["datacache"].set({"uri": NA + ident, "label": "old"}, identifier=ident,
                         record_time=datetime.datetime(2026, 12, day, 9).isoformat())


def harvest(cfg):
    """(the changes made in order, the weekly files read)"""
    site = cfg["harvester"].protocol.session
    site.asked = []
    cfg["harvester"].prepare(0, 1)
    changes = [(c, i) for c, i, _, _ in _applied(cfg)]
    return changes, [a[3:-4] for a in site.asked[1:]]


def _applied(cfg):
    harvester = cfg["harvester"]
    for change in harvester.crawl():
        harvester.process_change(*change)
        yield change


def label(cfg, ident):
    row = cfg["datacache"].get(ident)
    return row and row["data"]["label"]


def test_back_to_the_first_file_with_nothing_new(cfg):
    site = cfg["harvester"].protocol.session
    hold(cfg, "00000001", 10)
    hold(cfg, "00000002", 1)
    site.weeks = {
        "202646": [person("00000009", 2)],                      # never read
        "202647": [person("00000001", 10)],                     # held already
        "202648": [person("00000002", 12, name="二"), person("00000003", 12, "n")],
        "202649": [person("00000002", 18, name="三")],
    }
    changes, read = harvest(cfg)
    assert read == ["202649", "202648", "202647"]
    # the oldest file's first, and a record once, as it is now
    assert changes == [("update", "00000003"), ("update", "00000002")]
    assert label(cfg, "00000002") == "三" and label(cfg, "00000003") == "見本, 花子"
    assert harvest(cfg) == ([], ["202649"])


def test_deleted_records(cfg):
    site = cfg["harvester"].protocol.session
    hold(cfg, "00000001", 5)
    hold(cfg, "00000002", 5)
    cfg["recordcache"].set({"id": NA + "00000001", "type": "Person"},
                           identifier="00000001##quaPerson")
    site.weeks = {"202647": [person("00000002", 5)],
                  "202648": [person("00000003", 12, "n")],
                  "202649": [person("00000001", 18, "d"), person("00000003", 18, "d")]}
    changes, read = harvest(cfg)
    # 00000003 came and went: never stored, and no news to stop for
    assert changes == [("delete", "00000001")] and read == ["202649", "202648"]
    assert "00000001" not in cfg["datacache"]
    assert "00000001##quaPerson" not in cfg["recordcache"]
    assert [e["change"] for e in ChangeLog(cfg["all_configs"]).entries(
        ChangeLog(cfg["all_configs"]).path("japan"))] == ["delete"]


def test_a_file_that_cannot_be_read_changes_nothing(cfg):
    site = cfg["harvester"].protocol.session
    hold(cfg, "00000001", 1)
    site.weeks = {"202648": BROKEN, "202649": [person("00000001", 18)]}
    with pytest.raises(OSError):
        harvest(cfg)
    assert label(cfg, "00000001") == "old"


def test_more_than_the_listed_files_hold(cfg, caplog):
    site = cfg["harvester"].protocol.session
    hold(cfg, "00000001", 1)
    site.weeks = {"202649": [person("00000001", 18)]}
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert harvest(cfg)[0] == [("update", "00000001")]
    assert "the whole file is needed again" in caplog.text


def test_nothing_loaded_or_nothing_listed(cfg, caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert harvest(cfg) == ([], [])
    assert "load the whole file first" in caplog.text
    hold(cfg, "00000001", 1)
    with pytest.raises(ValueError, match="no weekly file"):
        harvest(cfg)


def test_one_worker_does_it_in_phase_2(cfg):
    hold(cfg, "00000001", 1)
    cfg["harvester"].protocol.session.weeks = {"202649": [person("00000001", 18)]}
    harvester = cfg["harvester"].prepare(0, 2)
    assert harvester.own_feed and harvester.get_record_list() == ({}, {})
    assert harvester.harvest_from_list(1, 2) == 0 and harvester.harvest_from_list(0, 2) == 1
