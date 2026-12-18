"""Where the time goes when the workers are off the cpu: each stage keeps
this process's cpu time beside its wall time, a worker its page faults and
context switches (rusage), `PhaseTimer.timed` names the time a loop spends
fetching its next record, and the reidentifier's one number is split into
collecting keys, looking them up and walking the tree. `lux timing-report`
shows the cpu share per stage and the rusage line; timing files from before
any of it read as before."""

import io
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.process.utils import timing, timing_report
from lux_pipeline.process.utils.timing import PhaseTimer
from test_reidentifier_batching import CountingIdMap, a_record, make_reidentifier


def make_timer(phase="merge", out_dir=None):
    return PhaseTimer(phase, out_dir=out_dir, stream=io.StringIO())


def busy(seconds):
    end = time.process_time() + seconds
    while time.process_time() < end:
        pass


def test_a_stage_keeps_its_cpu_beside_its_wall_time():
    t = make_timer()
    with t.stage("working"):
        busy(0.05)
    with t.stage("waiting"):
        time.sleep(0.05)
    s = t.summary()["stages"]
    assert s["working"]["cpu_seconds"] >= 0.04
    assert s["waiting"]["seconds"] >= 0.04 and s["waiting"]["cpu_seconds"] < 0.02


def test_a_stage_added_without_cpu_has_none():
    t = make_timer()
    t.add("sort", 12.0)
    t.add("measured", 5.0, cpu=4.0)
    s = t.summary()["stages"]
    assert s["sort"]["cpu_seconds"] is None and s["measured"]["cpu_seconds"] == 4.0


def test_the_summary_has_the_workers_rusage():
    t = make_timer()
    ru = t.summary()["rusage"]
    assert set(ru) == {"major_faults", "minor_faults", "voluntary_switches",
                       "involuntary_switches"}
    assert all(v >= 0 for v in ru.values())


def test_timed_times_each_fetch_and_yields_everything():
    t = make_timer()

    def slow_rows():
        for i in range(3):
            time.sleep(0.01)
            yield i

    got = []
    for row in t.timed("read", slow_rows()):
        got.append(row)
        time.sleep(0.02)  # the loop's own work is not the fetch's
    assert got == [0, 1, 2]
    calls, secs, _cpu = t.stages["read"]
    assert calls == 3 and 0.025 <= secs < 0.06


def test_timed_on_nothing():
    t = make_timer()
    assert list(t.timed("read", [])) == []
    assert t.stages["read"][0] == 0


def test_the_reidentifier_is_split_under_reidentify():
    idmap = CountingIdMap({})
    r = make_reidentifier(idmap)
    t = make_timer()
    with t.stage("reidentify"):
        r._reidentify(a_record(), "Person", True)
    names = set(t.stages)
    assert {"reidentify.collect", "reidentify.walk"} <= names
    top, kids = timing.split_stages(t.stages)
    assert set(kids["reidentify"]) <= {"reidentify.collect", "reidentify.lookup",
                                      "reidentify.walk", "reidentify.miss"}


def test_the_reidentifier_answers_the_same_without_a_timer(monkeypatch):
    monkeypatch.setattr(timing, "_active", None)
    from test_reidentifier_batching import a_record as rec
    idmap = CountingIdMap({})
    assert make_reidentifier(idmap)._reidentify(rec(), "Person", True) == \
        make_reidentifier(CountingIdMap({}))._reidentify(rec(), "Person", True)


# --- the report ---------------------------------------------------------------


def write(d, slice_n, stages, rusage=None, seconds=100.0, cpu=40.0):
    d.mkdir(parents=True, exist_ok=True)
    js = {"phase": "export", "slice": slice_n, "records": 1000, "seconds": seconds,
          "cpu_seconds": cpu, "complete": True, "records_per_second": 1000 / seconds,
          "stages": stages}
    if rusage is not None:
        js["rusage"] = rusage
    (d / f"timing-export-{slice_n}.json").write_text(json.dumps(js))


def test_the_report_shows_each_stages_cpu_share_and_the_rusage(tmp_path):
    for n in (0, 1):
        write(tmp_path, n,
              {"transform": {"calls": 500, "seconds": 50.0, "cpu_seconds": 20.0},
               "read": {"calls": 500, "seconds": 30.0, "cpu_seconds": 3.0},
               "sort": {"calls": 1, "seconds": 5.0, "cpu_seconds": None}},
              rusage={"major_faults": 4000, "minor_faults": 10, "voluntary_switches": 50,
                      "involuntary_switches": 30000})
    s = timing_report.summarise(timing_report.load(str(tmp_path))["export"])
    assert timing_report.cpu_share(s, "transform") == 40.0
    assert timing_report.cpu_share(s, "read") == 10.0
    assert timing_report.cpu_share(s, "sort") is None
    assert s["rusage"]["major_faults"] == 8000
    lines = timing_report.report_lines("export", s)
    text = "\n".join(lines)
    assert "workers: 8,000 major page faults (40.0/s a worker)" in text
    assert "paging: memory is short" in text
    assert "the cpu is being taken away" in text
    row = next(l for l in lines if l.strip().startswith("transform"))
    assert row.rstrip().endswith("40%")
    row = next(l for l in lines if l.strip().startswith("sort"))
    assert not row.rstrip().endswith("%")


def test_timing_files_from_before_read_as_before(tmp_path):
    write(tmp_path, 0, {"transform": {"calls": 500, "seconds": 50.0}})
    s = timing_report.summarise(timing_report.load(str(tmp_path))["export"])
    assert s["stage_cpu"] == {} and s["rusage"] is None
    assert timing_report.cpu_share(s, "transform") is None
    assert timing_report.rusage_line(s) is None
    assert any(l.strip().startswith("transform") for l in timing_report.report_lines("export", s))


def test_a_real_timer_round_trips_through_the_report(tmp_path):
    t = make_timer("export", out_dir=str(tmp_path))
    with t.stage("transform"):
        busy(0.2)
    t.step()
    t.finish()
    s = timing_report.summarise(timing_report.load(str(tmp_path))["export"])
    assert timing_report.cpu_share(s, "transform") is not None
    assert s["rusage"] is not None
