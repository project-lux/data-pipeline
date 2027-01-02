"""The event logs (`lux_pipeline.log`): dates, diffs and merges each in
their own JSONL file in a run, a count in the worker's log, a plain warning
outside a run."""

import json
import logging
from pathlib import Path

import pytest

from lux_pipeline.log import (about_record, enter_record, event, event_counts, event_summary,
                              leave_record, send_events_to)
from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.process.reconciler import Reconciler
from lux_pipeline.process.tasks._task_manager import TaskManager, _run_worker
from lux_pipeline.process.utils.mapper_utils import make_datetime, validate_timespans
from lux_pipeline.progress import Run

logger = logging.getLogger("lux_pipeline")

JUNK = "not a date at all"


def lines(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


@pytest.fixture(autouse=True)
def _restore_logger():
    saved = (list(logger.handlers), logger.level)
    yield
    for h in list(logger.handlers):
        logger.removeHandler(h)
    for h in saved[0]:
        logger.addHandler(h)
    logger.setLevel(saved[1])


class Named:
    """Something whose method names the record it works on."""

    name = "ycba"

    @about_record(lambda self, identifier, *rest: (self.name, identifier))
    def work(self, identifier, what):
        what()


def test_outside_a_run_an_event_is_a_warning_as_before(caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        event("merges", "FAILED TO BUILD: x", failure="reference_no_equivalents")
    assert "FAILED TO BUILD: x" in caplog.text
    assert event_counts() == {}


def test_in_a_run_events_go_to_their_files_with_the_record_and_not_the_log(tmp_path, caplog):
    prefix = str(tmp_path / "merge-1")
    send_events_to(prefix, "w3")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        Named().work("123", lambda: event("merges", "Can't merge a and b", level=logging.ERROR,
                                          failure="conflicting_value", values=["a", "b"]))
        event("merges", "no record named", failure="x", uri=None)
    assert "Can't merge" not in caplog.text
    got = lines(Path(prefix, "errors", "merges-w3.jsonl"))
    assert got[0]["message"] == "Can't merge a and b" and got[0]["level"] == "ERROR"
    assert (got[0]["source"], got[0]["record"]) == ("ycba", "123")
    assert got[0]["failure"] == "conflicting_value" and got[0]["values"] == ["a", "b"]
    # the record is named only while the method runs; a field of None is left out
    assert "record" not in got[1] and "uri" not in got[1]
    assert not Path(prefix, "errors", "dates-w3.jsonl").exists()
    assert event_summary(prefix) == ["merges: 2 failed merges, in errors/merges-w3.jsonl"]


def test_events_are_written_whatever_the_runs_log_level(tmp_path):
    prefix = str(tmp_path / "load-1")
    logger.setLevel(logging.ERROR)
    send_events_to(prefix, "w0")
    event("dates", "Failed to parse date: x", problem="unparseable")
    assert len(lines(Path(prefix, "errors", "dates-w0.jsonl"))) == 1


def test_a_date_no_parser_reads_is_an_event_for_every_record_though_it_is_cached(tmp_path):
    prefix = str(tmp_path / "reconcile-1")
    send_events_to(prefix, "w0")
    named = Named()
    named.work("1", lambda: make_datetime(JUNK))
    named.work("2", lambda: make_datetime(JUNK))
    got = lines(Path(prefix, "errors", "dates-w0.jsonl"))
    assert [g["record"] for g in got] == ["1", "2"]
    assert {g["problem"] for g in got} <= {"unparseable", "rejected"}
    assert all(g["value"] == JUNK for g in got)
    assert make_datetime("1850") is not None


def test_a_worker_writes_its_events_and_counts_them_in_its_log(tmp_path):
    class Dating(TaskManager):
        needs_configs = False

        def _distributed(self, n, cfgs, progress):
            make_datetime(JUNK)
            return n

    prefix = str(tmp_path / "load-2")
    assert _run_worker(Dating(None, max_workers=1), 0, prefix, "INFO") == 0
    assert lines(Path(prefix, "errors", "dates-w0.jsonl"))
    log = Path(Run(prefix).log_path(0)).read_text()
    assert "dates: 1 unparseable dates, in errors/dates-w0.jsonl" in log
    assert JUNK not in log


class Diffs:
    """The merged source's reconciler: `pairs` different-from pairs."""

    def __init__(self, pairs):
        self.pairs = pairs

    def reconcile(self, uri, which):
        return {b for a, b in self.pairs if a == uri} | {a for a, b in self.pairs if b == uri}

    def diff_origin(self, a, b):
        return "google_sheets row 7"


class Predicts:
    name = "wikidata"
    debug = False

    def __init__(self, uri):
        self.uri = uri

    def reconcile(self, record, reconcileType="all"):
        return self.uri


def a_reconciler(pairs, *reconcilers):
    r = object.__new__(Reconciler)
    r.global_reconciler = Diffs(pairs)
    r.reconcilers = list(reconcilers)
    r.debug = False
    return r


def record(*equivalents):
    return {"source": "ycba", "identifier": "obj/1",
            "data": {"id": "https://ycba/obj/1", "type": "Person", "_label": "x",
                     "equivalent": [{"id": e, "type": "Person"} for e in equivalents]}}


def test_a_prediction_different_from_says_is_different_is_a_diffs_event(tmp_path):
    prefix = str(tmp_path / "reconcile-2")
    send_events_to(prefix, "w1")
    rec = record("http://a/1")
    r = a_reconciler([("http://a/1", "http://b/2")], Predicts("http://b/2"))
    token = enter_record("ycba", "obj/1")
    try:
        r.call_reconcilers(rec, reconcileType="uri")
    finally:
        leave_record(token)
    assert [e["id"] for e in rec["data"]["equivalent"]] == ["http://a/1"]
    (got,) = lines(Path(prefix, "errors", "diffs-w1.jsonl"))
    assert got["conflict"] == "blocked" and got["reconciler"] == "wikidata"
    assert (got["predicted"], got["different_from"]) == ("http://b/2", "http://a/1")
    assert got["uri"] == "https://ycba/obj/1" and got["record"] == "obj/1"
    assert got["origin"] == "google_sheets row 7" and got["match_type"] == "uri"


def test_two_equivalents_already_different_are_a_diffs_event(tmp_path):
    prefix = str(tmp_path / "reconcile-3")
    send_events_to(prefix, "w0")
    rec = record("http://a/1", "http://b/2")
    a_reconciler([("http://a/1", "http://b/2")]).call_reconcilers(rec, reconcileType="uri")
    (got,) = lines(Path(prefix, "errors", "diffs-w0.jsonl"))
    assert got["conflict"] == "both_equivalent"
    assert got["equivalents"] == ["http://a/1", "http://b/2"] and got["dropped"] == "http://b/2"
    assert got["uri"] == "https://ycba/obj/1" and got["origin"] == "google_sheets row 7"


def test_an_equivalent_different_from_the_record_itself_is_a_diffs_event(tmp_path):
    prefix = str(tmp_path / "reconcile-4")
    send_events_to(prefix, "w0")
    m = object.__new__(Mapper)
    m.global_reconciler = Diffs([("https://ycba/obj/1", "http://b/2")])
    rec = record("http://b/2", "http://c/3")
    m.trash_different_from(rec)
    assert [e["id"] for e in rec["data"]["equivalent"]] == ["http://c/3"]
    (got,) = lines(Path(prefix, "errors", "diffs-w0.jsonl"))
    assert (got["conflict"], got["uri"], got["equivalent"]) == ("own_id", "https://ycba/obj/1",
                                                                 "http://b/2")


def test_a_record_the_mapper_raises_on_is_a_maps_event_naming_it(tmp_path):
    from lux_pipeline.process.base.acquirer import Acquirer

    class Raises:
        def transform(self, rec, rectype, reference=False):
            raise KeyError("xml")

    prefix = str(tmp_path / "reconcile-5")
    send_events_to(prefix, "w0")
    a = object.__new__(Acquirer)
    a.name, a.fetcher, a.debug, a.mapper = "orcid", None, False, Raises()
    a.recordcache = type("Cache", (dict,), {"__missing__": lambda self, key: None})()
    a.configs = type("C", (), {"ok_record_types": {"Person": "person"}})()
    a.config = {"type": "external"}
    a.do_fetch = lambda *args, **kw: {"identifier": "0000-1", "data": {"type": "Person"}}
    assert a.acquire("0000-1") is None
    (got,) = lines(Path(prefix, "errors", "maps-w0.jsonl"))
    assert (got["source"], got["record"], got["failure"]) == ("orcid", "0000-1", "exception")
    assert got["error"] == "KeyError: 'xml'" and got["at"].startswith("test_events.py:")
    assert got["outcome"] == "record dropped" and got["level"] == "ERROR"


def test_a_class_with_no_timespan_paths_is_a_dates_event_not_a_warning(tmp_path, caplog):
    prefix = str(tmp_path / "map-1")
    send_events_to(prefix, "w0")
    named = Named()
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        named.work("1", lambda: validate_timespans({"type": "Birth", "id": "x"}))
        named.work("2", lambda: validate_timespans({"type": "Birth", "id": "y"}))
    got = lines(Path(prefix, "errors", "dates-w0.jsonl"))
    assert [(g["record"], g["problem"], g["rectype"]) for g in got] == \
        [("1", "no_timespan_paths", "Birth"), ("2", "no_timespan_paths", "Birth")]
    assert "timespan paths" not in caplog.text
