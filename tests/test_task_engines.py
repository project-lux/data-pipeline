"""TaskManager and the null / mp / ray engines: each worker gets its own
status and log files, results come back by worker, failures propagate."""

import io
import json
import logging
import os
import subprocess
import sys
import time
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.tasks._task_manager import (
    LogStream, MpEngine, NullEngine, TaskManager, WorkerFailed,
    attach_worker_log_handler, make_engine, _run_worker,
)
from lux_pipeline.progress import Run, null_progress, read_status

logger = logging.getLogger("lux_pipeline")


class CountingManager(TaskManager):
    """Each worker reports a total of 10, advances 10, logs a line, writes
    its number to a file, and returns it. Module-level so spawned workers
    can unpickle it; needs no Config."""

    needs_configs = False

    def __init__(self, configs, max_workers=0, args=None, out_dir=None, fail=()):
        super().__init__(configs, max_workers, args)
        self.out_dir = out_dir
        self.fail = tuple(fail)

    def _distributed(self, n, cfgs, progress):
        progress(phase="count", description=f"worker {n}", total=10)
        if n in self.fail:
            raise ValueError(f"worker {n} was told to fail")
        for _ in range(10):
            progress(advance=1)
        logger.info(f"counted to ten in worker {n}")
        logger.debug("not at INFO")
        if self.out_dir:
            Path(self.out_dir, str(n)).write_text(str(n))
        return n


class PrintingManager(TaskManager):
    """A worker that still print()s, like the legacy loaders and
    PhaseTimer do; module-level so spawned workers can unpickle it."""

    needs_configs = False

    def _distributed(self, n, cfgs, progress):
        print(f"10000 in 1.8s from worker {n}")
        print("partial ", end="", file=sys.stderr)
        print("line", file=sys.stderr)
        print("no newline at the end", end="")
        return n


class FakeView:
    def __init__(self):
        self.refreshes = 0

    def refresh(self):
        self.refreshes += 1
        return False


class StubConfigs:
    max_workers = 4
    internal = {"ycba": {"name": "ycba"}}
    external = {"aat": {"name": "aat"}}
    results = {"merged": {"name": "merged"}}


@pytest.fixture(autouse=True)
def _restore_logger():
    saved = (list(logger.handlers), logger.level)
    yield
    for h in list(logger.handlers):
        logger.removeHandler(h)
    for h in saved[0]:
        logger.addHandler(h)
    logger.setLevel(saved[1])


# --- TaskManager -------------------------------------------------------------


def test_manager_reads_its_options_from_args():
    args = Namespace(my_worker=2, log="DEBUG", max_records=50)
    m = TaskManager(StubConfigs(), args=args)
    assert (m.max_workers, m.my_slice, m.log_level, m.max_records) == (4, 2, "DEBUG", 50)
    m2 = TaskManager(StubConfigs(), max_workers=9)
    assert (m2.max_workers, m2.my_slice, m2.log_level) == (9, -1, "INFO")


def test_prepare_single_covers_internal_external_and_results():
    m = TaskManager(StubConfigs())
    for name in ("ycba", "aat", "merged"):
        m.prepare_single(name)
    assert m.sources == [("internal", "ycba"), ("external", "aat"), ("results", "merged")]
    with pytest.raises(ValueError, match="Unknown source: nope"):
        m.prepare_single("nope")


def test_prepare_all_covers_internal_and_external_only():
    m = TaskManager(StubConfigs())
    m.prepare_all()
    assert m.sources == [("internal", "ycba"), ("external", "aat")]


def test_run_single_uses_the_loaded_config_and_no_files(tmp_path):
    m = CountingManager(StubConfigs(), max_workers=3, out_dir=str(tmp_path))
    assert m.run_single(2) == 2
    assert (tmp_path / "2").read_text() == "2"
    assert list(tmp_path.glob("*.status")) == []


def test_process_restores_the_config_after_running(tmp_path):
    cfgs = StubConfigs()
    m = CountingManager(cfgs, max_workers=1, out_dir=str(tmp_path))
    m.process("null", None, None)
    assert m.configs is cfgs


def test_unknown_engine_raises():
    with pytest.raises(ValueError, match="Unknown engine 'turbo'"):
        make_engine("turbo", TaskManager(StubConfigs()))


def test_base_distributed_is_abstract():
    with pytest.raises(NotImplementedError):
        TaskManager(StubConfigs()).run_single()


# --- the worker wrapper ------------------------------------------------------


def test_run_worker_writes_status_and_log_and_flushes_done(tmp_path):
    prefix = str(tmp_path / "count-1")
    m = CountingManager(None, max_workers=1)
    assert _run_worker(m, 0, prefix, "INFO") == 0
    st = read_status(Run(prefix).status_path(0))
    assert (st["completed"], st["total"], st["done"]) == (10, 10, True)
    assert st["description"] == "worker 0"
    assert st["phase"] == "count"
    log = Path(Run(prefix).log_path(0)).read_text()
    assert "INFO     counted to ten in worker 0" in log
    assert "not at INFO" not in log


def test_run_worker_marks_done_and_logs_on_failure(tmp_path):
    prefix = str(tmp_path / "count-2")
    m = CountingManager(None, max_workers=1, fail=(0,))
    with pytest.raises(ValueError):
        _run_worker(m, 0, prefix, "INFO")
    assert read_status(Run(prefix).status_path(0))["done"] is True
    assert "worker 0 failed: ValueError" in Path(Run(prefix).log_path(0)).read_text()


def test_run_worker_without_a_prefix_keeps_the_handlers(tmp_path):
    stream = io.StringIO()
    h = logging.StreamHandler(stream)
    logger.handlers[:] = [h]
    logger.setLevel(logging.INFO)
    m = CountingManager(None, max_workers=1, out_dir=str(tmp_path))
    assert _run_worker(m, 0, None) == 0
    assert logger.handlers == [h]
    assert "counted to ten in worker 0" in stream.getvalue()


def test_run_worker_captures_prints_into_the_log_when_asked(tmp_path, capsys):
    prefix = str(tmp_path / "print-1")
    before = (sys.stdout, sys.stderr)
    assert _run_worker(PrintingManager(None, max_workers=1), 0, prefix, "INFO", True) == 0
    assert (sys.stdout, sys.stderr) == before
    log = Path(Run(prefix).log_path(0)).read_text()
    assert "INFO     10000 in 1.8s from worker 0" in log
    assert "WARNING  partial line" in log
    # what was still buffered at the end is flushed, not lost
    assert "INFO     no newline at the end" in log
    assert capsys.readouterr() == ("", "")


def test_run_worker_leaves_stdout_alone_by_default(tmp_path, capsys):
    prefix = str(tmp_path / "print-2")
    _run_worker(PrintingManager(None, max_workers=1), 0, prefix, "INFO")
    out, err = capsys.readouterr()
    assert "10000 in 1.8s from worker 0" in out and "partial line" in err
    # nothing was logged either, so the (delayed) log file was never opened
    assert not Path(Run(prefix).log_path(0)).exists()


def test_run_worker_capture_needs_a_prefix(capsys):
    _run_worker(PrintingManager(None, max_workers=1), 0, None, "INFO", True)
    assert "10000 in 1.8s from worker 0" in capsys.readouterr().out


def test_log_stream_lines_levels_and_blank_lines():
    stream = io.StringIO()
    h = logging.StreamHandler(stream)
    h.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    logger.handlers[:] = [h]
    logger.setLevel(logging.INFO)
    ls = LogStream(logging.WARNING)
    assert ls.writable() and not ls.isatty()
    ls.write("one\n\n  two  \nthr")
    ls.write("ee\n")
    ls.flush()
    ls.flush()   # nothing buffered: nothing emitted
    assert stream.getvalue() == "WARNING one\nWARNING   two\nWARNING three\n"


def test_log_stream_does_not_recurse_when_a_handler_fails(monkeypatch):
    class FullDisk(io.StringIO):
        def write(self, s):
            raise OSError("disk full")
    # StreamHandler.emit catches the error and reports it through handleError
    logger.handlers[:] = [logging.StreamHandler(FullDisk())]
    logger.setLevel(logging.INFO)
    monkeypatch.setattr(logging, "raiseExceptions", True)
    ls = LogStream()
    monkeypatch.setattr(sys, "stderr", ls)   # where Handler.handleError reports
    ls.write("hello\n")                      # would recurse without the guard
    assert ls.buf == ""


def test_attach_worker_log_handler_replaces_everything_and_clamps(tmp_path):
    logger.addHandler(logging.NullHandler())
    logger.addHandler(logging.NullHandler())
    lg = attach_worker_log_handler(str(tmp_path / "p"), 3, "LOUD")
    assert len(lg.handlers) == 1
    assert lg.handlers[0].level == logging.INFO
    assert lg.handlers[0].baseFilename == str(tmp_path / "p" / "w3.log")
    assert lg.level == logging.INFO
    # delay=True: nothing on disk until something is logged (the run's
    # directory is made for it)
    assert not (tmp_path / "p" / "w3.log").exists()
    lg2 = attach_worker_log_handler(None, 0)
    assert isinstance(lg2.handlers[0], logging.NullHandler)


# --- null engine -------------------------------------------------------------


def test_null_engine_runs_only_my_slice(tmp_path):
    prefix = str(tmp_path / "null-1")
    args = Namespace(my_worker=1, log="INFO", max_records=-1)
    m = CountingManager(None, max_workers=3, args=args, out_dir=str(tmp_path))
    assert m.process("null", prefix, None) == [1]
    assert sorted(p.name for p in tmp_path.glob("null-1/*.status")) == ["w1.status"]
    assert (tmp_path / "1").exists() and not (tmp_path / "0").exists()


def test_null_engine_defaults_to_worker_zero(tmp_path):
    m = CountingManager(None, max_workers=2, out_dir=str(tmp_path))
    assert m.process("null", str(tmp_path / "p"), None) == [0]


def test_null_engine_failure_raises_worker_failed(tmp_path):
    m = CountingManager(None, max_workers=1, fail=(0,))
    with pytest.raises(WorkerFailed) as ex:
        m.process("null", str(tmp_path / "p"), None)
    assert ex.value.failures[0][0] == 0
    assert isinstance(ex.value.__cause__, ValueError)


# --- mp engine ---------------------------------------------------------------


def test_mp_engine_runs_every_worker_in_its_own_process(tmp_path):
    prefix = str(tmp_path / "count-3")
    m = CountingManager(None, max_workers=3, out_dir=str(tmp_path))
    view = FakeView()
    assert m.process("mp", prefix, view) == [0, 1, 2]
    for n in range(3):
        st = read_status(Run(prefix).status_path(n))
        assert (st["completed"], st["total"], st["done"]) == (10, 10, True)
        assert f"counted to ten in worker {n}" in Path(Run(prefix).log_path(n)).read_text()
        assert (tmp_path / str(n)).read_text() == str(n)
    assert view.refreshes >= 1


def test_mp_engine_raises_after_every_worker_finished(tmp_path):
    prefix = str(tmp_path / "count-4")
    m = CountingManager(None, max_workers=3, out_dir=str(tmp_path), fail=(1,))
    with pytest.raises(WorkerFailed) as ex:
        m.process("mp", prefix, None)
    assert [n for n, _ in ex.value.failures] == [1]
    assert "worker 1 was told to fail" in str(ex.value)
    # the others still ran to completion
    assert (tmp_path / "0").exists() and (tmp_path / "2").exists()
    assert read_status(Run(prefix).status_path(1))["done"] is True


def test_mp_engine_keeps_worker_prints_off_the_terminal(tmp_path, capfd):
    """capfd captures at the file-descriptor level, which is what a spawned
    worker inherits: the console view's region must not be written to."""
    prefix = str(tmp_path / "print-3")
    m = PrintingManager(None, max_workers=2)
    assert m.process("mp", prefix, None) == [0, 1]
    out, err = capfd.readouterr()
    assert "10000 in" not in out and "partial line" not in err
    for n in range(2):
        log = Path(Run(prefix).log_path(n)).read_text()
        assert f"INFO     10000 in 1.8s from worker {n}" in log
        assert "WARNING  partial line" in log


def test_mp_engine_without_a_prefix_writes_no_files(tmp_path):
    m = CountingManager(None, max_workers=2, out_dir=str(tmp_path))
    assert m.process("mp", None, None) == [0, 1]
    assert list(tmp_path.glob("*.status")) == []


# --- ray engine --------------------------------------------------------------


@pytest.mark.skipif(os.environ.get("LUX_TEST_RAY", "1") == "0", reason="LUX_TEST_RAY=0")
def test_ray_engine_runs_every_worker(tmp_path):
    ray = pytest.importorskip("ray")
    prefix = str(tmp_path / "ray-1")

    # Defined here, not at module level: Ray workers cannot import this test
    # module by name, and cloudpickle ships a locally defined class by value
    class RayCounting(TaskManager):
        needs_configs = False

        def __init__(self, out_dir):
            super().__init__(None, max_workers=2)
            self.out_dir = out_dir

        def _distributed(self, n, cfgs, progress):
            progress(total=10)
            progress(advance=10)
            logging.getLogger("lux_pipeline").info(f"ray worker {n}")
            Path(self.out_dir, str(n)).write_text(str(n))
            return n

    m = RayCounting(str(tmp_path))
    try:
        assert m.process("ray", prefix, FakeView()) == [0, 1]
    finally:
        ray.shutdown()
    for n in range(2):
        assert read_status(Run(prefix).status_path(n))["done"] is True
        assert (tmp_path / str(n)).read_text() == str(n)


PRIVATE_RAY = r"""
import json, os, stat, subprocess, sys
from pathlib import Path
from lux_pipeline.process.tasks._task_manager import TaskManager, make_engine
from lux_pipeline.progress import null_progress

class Pid(TaskManager):
    needs_configs = False
    def _distributed(self, n, cfgs, progress):
        return os.getpid()

assert "ray" not in sys.modules
engine = make_engine("ray", Pid(None, max_workers=1))
import ray
from ray._raylet import AuthenticationMode, get_authentication_mode
node = ray._private.worker.global_worker.node
temp = Path(node.get_session_dir_path()).parent
out = {"token": get_authentication_mode() == AuthenticationMode.TOKEN,
       "temp_dir": str(temp), "parent_mode": stat.S_IMODE(os.stat(temp.parent).st_mode),
       "ran": engine.run(None, None) is not None}
code = ("import ray; ray.init(address=%r, log_to_driver=False)\n"
        "@ray.remote\ndef f(): return 1\nprint('INTRUDER', ray.get(f.remote(), timeout=20))") % node.gcs_address
def driver(with_token):
    # another driver on the machine: without the token, and (the control,
    # so a refusal is the token's doing) with it; a few retries, not 20
    env = {k: v for k, v in os.environ.items() if with_token or not k.startswith("RAY_AUTH")}
    env["RAY_NUM_REDIS_GET_RETRIES"] = "3"
    try:
        r = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True,
                           timeout=60)
        return "INTRUDER" in r.stdout
    except subprocess.TimeoutExpired:
        return False
out["intruder"] = driver(False)
out["with_token"] = driver(True)
print("RESULT " + json.dumps(out))
"""


@pytest.mark.skipif(os.environ.get("LUX_TEST_RAY", "1") == "0", reason="LUX_TEST_RAY=0")
def test_the_ray_engine_starts_a_private_cluster(tmp_path):
    # in a fresh interpreter: the engine sets the token before importing ray
    pytest.importorskip("ray")
    planted = tmp_path / "shared"
    (planted / "ray").mkdir(parents=True)
    # another user's cluster, named where ray.init() with no address looks
    (planted / "ray" / "ray_current_cluster").write_text("127.0.0.1:1")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RAY_", "LUX_"))}
    env["RAY_TMPDIR"] = str(planted)
    r = subprocess.run([sys.executable, "-c", PRIVATE_RAY], env=env, capture_output=True,
                       text=True, timeout=120, cwd=str(Path(__file__).parent.parent))
    line = [l for l in r.stdout.splitlines() if l.startswith("RESULT ")]
    assert line, r.stderr[-3000:]
    out = json.loads(line[0][len("RESULT "):])
    assert out["ran"] and out["token"]
    assert not out["temp_dir"].startswith(str(planted))
    assert out["parent_mode"] == 0o700
    assert not Path(out["temp_dir"]).parent.exists(), "removed at exit"
    assert out["with_token"] is True, "the control: a driver with the token runs"
    assert out["intruder"] is False, "a driver without the token ran a task"


def test_ray_engine_without_ray_is_a_one_line_error(monkeypatch):
    import builtins
    real_import = builtins.__import__

    def no_ray(name, *a, **kw):
        if name == "ray":
            raise ImportError("No module named 'ray'")
        return real_import(name, *a, **kw)
    monkeypatch.setattr(builtins, "__import__", no_ray)
    with pytest.raises(RuntimeError, match="pip install"):
        make_engine("ray", TaskManager(StubConfigs()))
