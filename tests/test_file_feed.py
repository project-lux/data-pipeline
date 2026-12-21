"""The file-backed Activity Streams feed (`process/base/file_feed`): the
walk `ASProtocol` makes over HTTP, made over a directory, and
``lux harvest`` selecting a source that has one."""

import json
import logging
from types import SimpleNamespace

import pytest

from lux_pipeline.process.base.file_feed import (FileASProtocol, FileHarvester, activity,
                                                 feed_dir, inside, write_feed)
from lux_pipeline.process.tasks.harvest_task import HarvestManager

NS = "https://example.org/data/"


def config(tmp_path, **keys):
    return {"name": "unit", "namespace": NS, "type": "internal",
            "all_configs": SimpleNamespace(data_dir=str(tmp_path), allow_network=False),
            "datacache": None, **keys}


def acts(*items):
    return [activity(change, f"{NS}{ident}", "HumanMadeObject", f"2100-01-01T00:00:{i:02d}")
            for i, (change, ident) in enumerate(items)]


def test_the_directory_is_feedDir_under_data_dir_else_feeds_name(tmp_path):
    assert feed_dir(config(tmp_path)) == str(tmp_path / "feeds" / "unit")
    assert feed_dir(config(tmp_path, feedDir="elsewhere/f")) == str(tmp_path / "elsewhere" / "f")
    assert feed_dir(config(tmp_path, feedDir=str(tmp_path / "abs"))) == str(tmp_path / "abs")


def test_the_walk_is_newest_first_across_pages_with_each_record_once(tmp_path):
    d = tmp_path / "feeds" / "unit"
    write_feed(str(d), acts(("create", "a"), ("update", "b"), ("delete", "c"), ("update", "a")),
               {"a": {"id": f"{NS}a", "type": "HumanMadeObject", "_label": "A2"},
                "b": {"id": f"{NS}b", "type": "HumanMadeObject", "_label": "B"}},
               page_size=2)
    assert sorted(p.name for p in d.glob("page-*.json")) == ["page-1.json", "page-2.json"]
    proto = FileASProtocol(config(tmp_path))
    got = list(proto.crawl(last_harvest="2000-01-01T00:00:00"))
    # the newest activity of each record, newest first; a delete has no record
    assert [(c, i) for c, i, _, _ in got] == [("update", "a"), ("delete", "c"), ("update", "b")]
    assert got[0][2]["data"]["_label"] == "A2"
    assert got[1][2] == {}


def test_a_walk_stops_at_last_harvest(tmp_path):
    write_feed(str(tmp_path / "feeds" / "unit"), acts(("update", "a"), ("update", "b")),
               {k: {"id": f"{NS}{k}", "type": "HumanMadeObject"} for k in "ab"})
    proto = FileASProtocol(config(tmp_path))
    got = list(proto.crawl(last_harvest="2100-01-01T00:00:01"))
    assert [i for _, i, _, _ in got] == ["b"]


def test_a_record_file_missing_is_skipped(tmp_path, caplog):
    write_feed(str(tmp_path / "feeds" / "unit"), acts(("update", "a"), ("update", "b")),
               {"a": {"id": f"{NS}a", "type": "HumanMadeObject"}})
    proto = FileASProtocol(config(tmp_path))
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        got = list(proto.crawl(last_harvest="2000-01-01T00:00:00"))
    assert [i for _, i, _, _ in got] == ["a"]
    assert "no record file for b" in caplog.text


def test_nothing_outside_the_directory_is_read(tmp_path, caplog):
    d = tmp_path / "feeds" / "unit"
    write_feed(str(d), acts(("update", "a")), {"a": {"id": f"{NS}a", "type": "HumanMadeObject"}})
    (tmp_path / "secret.json").write_text(json.dumps({"orderedItems": []}))
    page = json.loads((d / "page-1.json").read_text())
    page["prev"] = {"id": "../../secret.json"}
    (d / "page-1.json").write_text(json.dumps(page))
    assert inside(str(d), "../../secret.json") is None
    assert inside(str(d), f"file://{tmp_path}/secret.json") is None
    assert inside(str(d), "page-1.json") == str((d / "page-1.json").resolve())
    proto = FileASProtocol(config(tmp_path))
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        assert proto.fetch_json("../../secret.json", "page") == {}
        list(proto.crawl(last_harvest="2000-01-01T00:00:00"))
    assert "is not in the feed directory" in caplog.text
    assert proto.default_fetcher().fetch("../../../secret") is None


def test_the_records_come_from_the_feed_not_the_sources_fetcher(tmp_path):
    class Network:
        enabled = False

        def fetch(self, ident):
            raise AssertionError("the network fetcher was asked")

    write_feed(str(tmp_path / "feeds" / "unit"), acts(("update", "a")),
               {"a": {"id": f"{NS}a", "type": "HumanMadeObject"}})
    proto = FileASProtocol(config(tmp_path, fetcher=Network()))
    assert [i for _, i, _, _ in proto.crawl(last_harvest="2000-01-01T00:00:00")] == ["a"]


def test_write_feed_refuses_an_identifier_leading_outside(tmp_path):
    with pytest.raises(ValueError, match="leads outside"):
        write_feed(str(tmp_path / "f"), [], {"../../x": {}})


def test_harvest_selects_a_source_with_a_file_feed_and_no_activitystreams(tmp_path):
    cfg = config(tmp_path)
    cfg["harvester"] = FileHarvester(cfg)
    other = config(tmp_path, name="plain")
    other["harvester"] = object()
    cfgs = SimpleNamespace(internal={"unit": cfg, "plain": other}, external={},
                           max_workers=1)
    m = HarvestManager.__new__(HarvestManager)
    m.configs, m.sources, m.endpoint = cfgs, [], None
    m.maybe_add("internal", cfg)
    m.maybe_add("internal", other)
    assert m.sources == [("internal", "unit")]
