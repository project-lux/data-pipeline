"""scripts/harvest-ndl-names.py: NDL's names fetched one at a time, taken up
where it stopped, and stopped when NDL refuses. No network: the session is
a stub, and nothing sleeps."""

import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

from lux_pipeline.process.base.loader import Loader

PATH = Path(__file__).parent.parent / "scripts" / "harvest-ndl-names.py"
spec = importlib.util.spec_from_file_location("harvest_ndl_names", PATH)
harvest = importlib.util.module_from_spec(spec)
spec.loader.exec_module(harvest)

A, B, C = "00000001", "00000002", "00000003"


def record(ident, kind="ndlna"):
    return {"uri": f"http://id.ndl.go.jp/auth/{kind}/{ident}", "label": "夏目, 漱石\t1867"}


class Session:
    """Answers each id from its list, the last one again and again: a
    record, a status, a (status, headers) or an exception."""

    def __init__(self, **answers):
        self.answers = {k.strip("_"): list(v) if isinstance(v, list) else [v]
                        for k, v in answers.items()}
        self.asked = []

    def get(self, url, timeout=None):
        ident = url.rsplit("/", 1)[1].removesuffix(".json")
        self.asked.append(ident)
        left = self.answers[ident]
        a = left.pop(0) if len(left) > 1 else left[0]
        if isinstance(a, Exception):
            raise a
        if isinstance(a, dict):
            return SimpleNamespace(status_code=200, headers={}, content=json.dumps(a).encode())
        if isinstance(a, bytes):
            return SimpleNamespace(status_code=200, headers={}, content=a)
        status, headers = a if isinstance(a, tuple) else (a, {})
        return SimpleNamespace(status_code=status, headers=headers, content=b"")


def make(tmp_path, session):
    waits = []
    h = harvest.Harvest(str(tmp_path), 2, session, sleep=waits.append)
    return h, waits


def lines(path):
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


def test_records_and_what_is_not_a_name(tmp_path):
    s = Session(_00000001=record(A), _00000002=404, _00000003=record(C, "ndlsh"))
    h, waits = make(tmp_path, s)
    assert h.run([A, B, C]) == 0
    (line,) = lines(tmp_path / "names.tabjson")
    ident, data = line.split("\t", 1)
    assert ident == A and json.loads(data) == record(A)
    assert lines(tmp_path / "missing.tsv") == [f"{B}\t404", f"{C}\tis http://id.ndl.go.jp/auth/ndlsh/{C}"]
    # the first at once, then two seconds from one to the next
    assert waits[0] == 0 and all(1.9 < w <= 2 for w in waits[1:])


def test_it_goes_on_where_it_was_and_mends_a_line_cut_short(tmp_path):
    h, _ = make(tmp_path, Session(_00000001=record(A), _00000002=404))
    h.run([A, B])
    with open(tmp_path / "names.tabjson", "ab") as fh:
        fh.write(f'{C}\t{{"uri": "http'.encode())
    s = Session(_00000003=record(C))
    h, _ = make(tmp_path, s)
    assert h.run([A, B, C]) == 0 and s.asked == [C]
    assert [l.split("\t")[0] for l in lines(tmp_path / "names.tabjson")] == [A, C]
    assert all(json.loads(l.split("\t", 1)[1]) for l in lines(tmp_path / "names.tabjson"))


def test_a_name_ndl_moved_is_stored_once_under_its_own_id(tmp_path):
    h, _ = make(tmp_path, Session(_00000001=record(B), _00000002=record(B)))
    assert h.run([A, B]) == 0
    assert [l.split("\t")[0] for l in lines(tmp_path / "names.tabjson")] == [B]
    assert lines(tmp_path / "missing.tsv") == [f"{A}\tis {harvest.NAMES}{B}"]


def test_errors_wait_longer_each_time_and_come_again_at_the_end(tmp_path):
    s = Session(_00000001=[500, requests.ConnectionError(), b"<html>", record(A)], _00000002=record(B))
    h, waits = make(tmp_path, s)
    assert h.run([A, B]) == 0
    assert s.asked == [A, A, A, B, A]
    assert [w for w in waits if w >= 60] == [60, 120, 240]


def test_what_always_fails_is_left_for_another_run(tmp_path):
    h, _ = make(tmp_path, Session(_00000001=500, _00000002=record(B)))
    assert h.run([A, B]) == 1
    assert not (tmp_path / "missing.tsv").exists() and A not in h.done


def test_refused_it_stops(tmp_path):
    s = Session(_00000001=403)
    h, _ = make(tmp_path, s)
    with pytest.raises(harvest.Stop, match="refused"):
        h.run([A, B])
    assert s.asked == [A]
    s = Session(_00000001=(429, {"Retry-After": "7200"}), _00000002=429)
    h, waits = make(tmp_path, s)
    with pytest.raises(harvest.Stop, match="429"):
        h.run([A, B])
    assert len(s.asked) == harvest.REFUSED and 7200 in waits


def test_with_nothing_working_it_stops(tmp_path):
    ids = [f"{n:08d}" for n in range(1, 40)]
    h, waits = make(tmp_path, Session(**{f"_{i}": 503 for i in ids}))
    with pytest.raises(harvest.Stop, match="errors running"):
        h.run(ids)
    assert 86400 * 0.9 < sum(waits) < 86400 * 1.2


def test_the_file_is_what_lux_load_reads(tmp_path):
    h, _ = make(tmp_path, Session(_00000001=record(A), _00000002=record(B)))
    h.run([A, B])
    ldr = Loader({"name": "japan", "namespace": harvest.NAMES, "datacache": {},
                  "all_configs": SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path)),
                  "input_files": {"records": [{"path": "names.tabjson", "type": "lines/tabjson"}]}})
    ldr.prepare(0, 1)
    ldr.process()
    assert ldr.out_cache == {A: record(A), B: record(B)}


def test_only_one_runs_in_a_directory(tmp_path):
    import fcntl
    (tmp_path / "ids.txt").write_text("")
    with open(tmp_path / ".lock", "w") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        assert harvest.main([str(tmp_path)]) == 1
    assert harvest.main([str(tmp_path)]) == 0
