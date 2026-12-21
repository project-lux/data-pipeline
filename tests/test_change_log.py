"""`ChangeLog`: the harvest's record of what changed, for `lux update`."""

import json
import multiprocessing
import os
from types import SimpleNamespace

import pytest

from lux_pipeline.process.change_log import ChangeLog


def make_log(tmp_path):
    return ChangeLog(SimpleNamespace(data_dir=str(tmp_path)))


def entry(n, change="update"):
    return {"change": change, "identifier": f"id/{n}", "uri": f"https://x.org/id/{n}",
            "type": "HumanMadeObject", "time": "2026-12-21T00:00:00"}


def test_record_appends_one_line_each_and_makes_the_directory(tmp_path):
    log = make_log(tmp_path)
    assert log.pending() == {}
    log.record("ycba", entry(1, "create"))
    log.record("ycba", entry(2, "delete"))
    log.record("ypm", entry(3))
    path = tmp_path / "changes" / "ycba.jsonl"
    lines = path.read_text().splitlines()
    assert [json.loads(l) for l in lines] == [entry(1, "create"), entry(2, "delete")]
    assert "https://x.org/id/1" in lines[0]     # slashes left as they are
    assert log.pending() == {"ycba": 2, "ypm": 1}
    assert log.pending("ycba") == {"ycba": 2}
    assert log.pending("yuag") == {"yuag": 0}


def test_take_entries_done(tmp_path, caplog):
    log = make_log(tmp_path)
    assert log.take("ycba", "20261221") is None       # nothing to take
    log.record("ycba", entry(1))
    log.record("ycba", entry(2))
    taken = log.take("ycba", "20261221")
    assert taken == str(tmp_path / "changes" / "ycba.20261221.jsonl")
    assert not (tmp_path / "changes" / "ycba.jsonl").exists()
    # a taken file not yet done is still waiting
    assert log.pending() == {"ycba": 2}
    assert log.taken() == [taken] and log.taken("ycba") == [taken] and log.taken("ypm") == []

    # appends after the take start a new file
    log.record("ycba", entry(3))
    assert log.pending() == {"ycba": 3}

    # blank and bad lines in a taken file are skipped, a bad one logged
    with open(taken, "a") as fh:
        fh.write("\n{not json\n[1, 2]\n")
    assert list(log.entries(taken)) == [entry(1), entry(2)]
    assert "not JSON" in caplog.text and "not a JSON object" in caplog.text

    done = log.done(taken)
    assert done == str(tmp_path / "changes" / "done" / "ycba.20261221.jsonl")
    assert os.path.exists(done) and not os.path.exists(taken)
    assert log.pending() == {"ycba": 1} and log.taken() == []

    # a label already taken (or done) is refused
    with pytest.raises(FileExistsError):
        log.take("ycba", "20261221")
    assert log.take("ycba", "20261222").endswith("ycba.20261222.jsonl")


def test_an_empty_file_is_nothing_to_take(tmp_path):
    log = make_log(tmp_path)
    os.makedirs(tmp_path / "changes")
    (tmp_path / "changes" / "ycba.jsonl").write_text("")
    assert log.take("ycba", "a") is None
    assert os.listdir(tmp_path / "changes") == []


@pytest.mark.parametrize("source,label", [("../x", "a"), ("ycba", "a/b"), ("ycba", "a.b"), ("", "a")])
def test_names_that_are_not_one_file_name_part_are_refused(tmp_path, source, label):
    log = make_log(tmp_path)
    with pytest.raises(ValueError):
        log.take(source, label)
    if source != "ycba":
        with pytest.raises(ValueError):
            log.record(source, entry(1))


# --- several processes --------------------------------------------------------

def append_many(data_dir, worker, count, padding):
    log = ChangeLog(SimpleNamespace(data_dir=data_dir))
    for n in range(count):
        e = entry(f"{worker}-{n}")
        e["padding"] = padding      # long lines: a torn write would show
        log.record("ycba", e)


def test_concurrent_appends_land_whole_lines(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    procs = [ctx.Process(target=append_many, args=(str(tmp_path), w, 200, "x" * 5000))
             for w in range(2)]
    for p in procs:
        p.start()
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    log = make_log(tmp_path)
    taken = log.take("ycba", "all")
    got = [e["identifier"] for e in log.entries(taken)]
    assert len(got) == 400
    assert sorted(got) == sorted(f"id/{w}-{n}" for w in range(2) for n in range(200))
    # each worker's lines in the order it wrote them
    for w in range(2):
        mine = [g for g in got if g.startswith(f"id/{w}-")]
        assert mine == [f"id/{w}-{n}" for n in range(200)]


def test_take_while_another_process_appends_loses_nothing(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    writer = ctx.Process(target=append_many, args=(str(tmp_path), 0, 2000, "y" * 200))
    writer.start()
    log = make_log(tmp_path)
    taken = []
    n = 0
    while writer.is_alive() or (tmp_path / "changes" / "ycba.jsonl").exists():
        path = log.take("ycba", f"t{n:05d}")
        n += 1
        if path:
            taken.append(path)
        if not writer.is_alive() and path is None:
            break
    writer.join(60)
    assert writer.exitcode == 0
    path = log.take("ycba", "last")
    if path:
        taken.append(path)
    got = [e["identifier"] for p in taken for e in log.entries(p)]
    assert got == [f"id/0-{n}" for n in range(2000)]
