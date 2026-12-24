"""`lux update`'s changes step (docs/incremental-update-spec.md, "Step 1"):
taking the change logs, folding them per record, resolving the deleted
records against the idmap, and what it writes in the update's work
directory."""

import json
import logging
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.process.update.changes import ChangesStep, fold
from lux_pipeline.process.update.work import WorkDir
from lux_pipeline.storage.idmap.memory import IdMap

YCBA = "https://lux.britishart.yale.edu/data/"
TEST = "http://test.example.com/"
YUID = "https://lux.collections.yale.edu/data/object/"


class Cfgs:
    ok_record_types = {"HumanMadeObject": "object", "Person": "person", "Type": "concept",
                       "Material": "concept"}
    parent_record_types = {"Material": "Type"}

    def __init__(self, tmp_path):
        self.data_dir = str(tmp_path / "data")
        os.makedirs(self.data_dir, exist_ok=True)
        self.internal = {"ycba": {"name": "ycba", "namespace": YCBA}}
        self.external = {"test": {"name": "test", "namespace": TEST}}

    def make_qua(self, uri, typ):
        if typ not in self.ok_record_types:
            raise ValueError(f"Unknown type: {typ}")
        return f"{uri}##qua{self.parent_record_types.get(typ, typ)}"


def entry(change, ident, time, uri=True, typ="HumanMadeObject"):
    return {"change": change, "identifier": ident,
            "uri": f"{YCBA}{ident}" if uri else None, "type": typ if uri else None,
            "time": time}


@pytest.fixture
def env(tmp_path):
    cfgs = Cfgs(tmp_path)
    idmap = IdMap()
    work = tmp_path / "update" / "work"

    class Env:
        def __init__(self):
            self.cfgs, self.idmap, self.work = cfgs, idmap, work
            self.log = ChangeLog(cfgs)
            self.cleared = []

        def record(self, source, *entries):
            for e in entries:
                self.log.record(source, e)

        def seed(self, yuid, *uris, typ="HumanMadeObject"):
            idmap._add(yuid)
            for u in uris:
                idmap.set(cfgs.make_qua(u, typ), yuid)

        def collect(self, label="2026-12-21-090000"):
            step = ChangesStep(cfgs, str(work), label=label, idmap=idmap)
            step.clear_queues = lambda: self.cleared.append(True)
            return step.run()

        def written(self, name):
            return json.loads((work / name).read_text())

    return Env()


# --- folding -----------------------------------------------------------------


def test_create_then_delete_is_a_delete():
    changed, deleted = fold(list(enumerate([entry("create", "o/1", "2026-12-01T10:00:00"),
                                            entry("delete", "o/1", "2026-12-01T11:00:00",
                                                  uri=False)])))
    assert changed == []
    # the delete of a record harvested after the create knows its URI from it
    assert deleted == {"o/1": {"identifier": "o/1", "uri": f"{YCBA}o/1",
                               "type": "HumanMadeObject"}}


def test_delete_then_create_is_a_changed_record():
    changed, deleted = fold(list(enumerate([entry("delete", "o/1", "2026-12-01T10:00:00"),
                                            entry("create", "o/1", "2026-12-01T11:00:00")])))
    assert changed == ["o/1"] and deleted == {}


def test_two_updates_are_one_changed_record():
    changed, deleted = fold(list(enumerate([entry("update", "o/1", "2026-12-01T10:00:00"),
                                            entry("update", "o/2", "2026-12-01T10:30:00"),
                                            entry("update", "o/1", "2026-12-01T11:00:00")])))
    assert changed == ["o/2", "o/1"] and deleted == {}


def test_the_newest_time_wins_whatever_the_order_read():
    changed, deleted = fold(list(enumerate([entry("create", "o/1", "2026-12-01T12:00:00"),
                                            entry("delete", "o/1", "2026-12-01T09:00:00")])))
    assert changed == ["o/1"] and deleted == {}


def test_the_order_read_breaks_a_tie():
    changed, deleted = fold(list(enumerate([entry("update", "o/1", "2026-12-01T12:00:00"),
                                            entry("delete", "o/1", "2026-12-01T12:00:00")])))
    assert changed == [] and list(deleted) == ["o/1"]


# --- the step -----------------------------------------------------------------


def test_changed_and_deleted_records_are_written(env):
    y1 = f"{YUID}1"
    env.seed(y1, f"{YCBA}o/2", f"{TEST}x")
    env.record("ycba", entry("update", "o/1", "2026-12-01T10:00:00"),
               entry("delete", "o/2", "2026-12-01T10:00:00"))
    out = env.collect()
    data = env.written("changes.json")
    assert data["changed"] == {"ycba": ["o/1"]}
    assert data["deleted"] == {"ycba": [{"identifier": "o/2", "uri": f"{YCBA}o/2",
                                          "type": "HumanMadeObject"}]}
    assert data["taken"] == [os.path.join(env.log.directory, "ycba.2026-12-21-090000.jsonl")]
    assert env.written("deleted.json") == [{"qua": f"{YCBA}o/2##quaHumanMadeObject", "yuid": y1,
                                            "members_left": [f"{TEST}x##quaHumanMadeObject"]}]
    assert out["deleted_members"] == 1 and out["nothing_to_do"] is False
    # the reference queues are emptied for the reconcile
    assert env.cleared == [True]
    # nothing taken from the idmap: the identify step deletes
    assert env.idmap.get(f"{YCBA}o/2##quaHumanMadeObject") == y1
    # taken, not done: the export step (5c) moves them
    assert env.log.taken("ycba") == data["taken"]


def test_external_logs_are_moved_to_done_unread(env, caplog):
    env.record("test", {"change": "update", "identifier": "x", "uri": f"{TEST}x",
                        "type": "Person", "time": "2026-12-01T10:00:00"})
    env.record("ycba", entry("update", "o/1", "2026-12-01T10:00:00"))
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        out = env.collect()
    assert out["external"] == {"test": 1}
    assert "test: 1 change(s) of an external source not acted on" in caplog.text
    assert env.log.taken("test") == []
    assert os.listdir(env.log.done_directory) == ["test.2026-12-21-090000.jsonl"]
    assert "test" not in env.written("changes.json")["changed"]


def test_a_deleted_record_the_map_does_not_hold_is_an_event_and_dropped(env, caplog):
    env.record("ycba", entry("delete", "o/9", "2026-12-01T10:00:00"),
               entry("update", "o/1", "2026-12-01T10:00:00"))
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        out = env.collect()
    [rec] = [r for r in caplog.records if r.name == "lux_pipeline.identity"]
    assert rec.lux_event["failure"] == "delete_unknown"
    assert rec.lux_event["identifier"] == "o/9" and rec.lux_event["source"] == "ycba"
    assert env.written("deleted.json") == []
    assert out["deleted_members"] == 0


def test_a_delete_with_no_uri_tries_every_class(env):
    y1 = f"{YUID}1"
    env.idmap._add(y1)
    env.idmap.set(f"{YCBA}c/1##quaType", y1)
    env.record("ycba", entry("delete", "c/1", "2026-12-01T10:00:00", uri=False))
    env.collect()
    assert env.written("deleted.json") == [{"qua": f"{YCBA}c/1##quaType", "yuid": y1,
                                            "members_left": []}]


def test_a_file_an_earlier_update_took_is_taken_up_again(env):
    env.record("ycba", entry("update", "o/1", "2026-12-01T10:00:00"))
    earlier = env.log.take("ycba", "2026-12-20-090000")
    env.record("ycba", entry("update", "o/2", "2026-12-02T10:00:00"))
    env.collect()
    data = env.written("changes.json")
    assert data["changed"] == {"ycba": ["o/1", "o/2"]}
    assert data["taken"] == [earlier, os.path.join(env.log.directory,
                                                   "ycba.2026-12-21-090000.jsonl")]


def test_a_rerun_of_the_step_with_the_same_label_takes_under_another(env):
    env.record("ycba", entry("update", "o/1", "2026-12-01T10:00:00"))
    env.collect()
    env.record("ycba", entry("update", "o/2", "2026-12-02T10:00:00"))
    env.collect()
    data = env.written("changes.json")
    assert data["changed"] == {"ycba": ["o/1", "o/2"]}
    assert [os.path.basename(p) for p in data["taken"]] == [
        "ycba.2026-12-21-090000.jsonl", "ycba.2026-12-21-090000_2.jsonl"]


def test_an_empty_change_set_is_nothing_to_do(env):
    out = env.collect()
    assert out["nothing_to_do"] is True
    assert env.written("changes.json")["changed"] == {}
    assert env.written("deleted.json") == []
    # nothing anywhere else: the queues are left alone
    assert env.cleared == []


def test_only_unknown_deletes_is_nothing_to_do_and_the_files_are_done(env):
    env.record("ycba", entry("delete", "o/9", "2026-12-01T10:00:00"))
    out = env.collect()
    assert out["nothing_to_do"] is True and env.cleared == []
    assert env.log.taken() == []
    assert os.listdir(env.log.done_directory) == ["ycba.2026-12-21-090000.jsonl"]


def test_the_label_is_the_runs_time():
    from datetime import datetime
    assert WorkDir.time_label(datetime(2026, 12, 21, 9, 5, 7)) == "2026-12-21-090507"
