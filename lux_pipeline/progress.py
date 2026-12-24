"""Progress reporting for long-running components.

A component that does a lot of work (a loader, harvester, index loader, one
of the phase functions, `PhaseTimer`) accepts ``progress=null_progress`` and
calls it as it goes::

    progress(total=n)              # once, when the count is known
    progress(advance=1)            # per unit of work
    progress(description="ycba")   # what it is working on now
    progress(phase="references")   # a worker that runs two phases says so
    progress(completed=n)          # set the count outright
    progress(done=True)            # on the way out
    progress(reset=True)           # a second pass starts: from zero, no total, not done

It never knows whether anything is listening. The default listener is
`null_progress`, which costs one function call. The other listener this
module provides is `StatusWriter`, which keeps running totals and rewrites
one small JSON file describing the worker; the console UI (``lux watch``)
reads those files exactly as it tails the workers' log files. Any process,
however it was started -- a ``lux`` engine, one ``lux --my-worker`` slice
per process, a developer at a prompt -- can therefore be watched.

Design rules:

* ``progress()`` must be cheap enough to call per record: a dict update and a
  ``time.monotonic()`` compare. I/O happens only when the throttle elapses or
  on ``flush()``.
* No imports from ``rich``, ``multiprocessing``, ``ray`` or anything under
  ``lux_pipeline/cli``. This module sits at the bottom of the import stack
  alongside ``timing.py``.
* Paths are chosen by the caller (the engine or a ``--my-worker`` slice). A run
  is a directory, ``<log_dir>/<command>-<timestamp>/`` (its "prefix"), and
  the names inside it are defined here (`Run`) so every reader finds
  the files: ``run.json``,
  ``driver.log``, ``driver.timing``, ``stdout.log``, and per worker
  ``w<n>.status``, ``.log``, ``.timing``, ``.distance``, ``.out``. A
  ``lux build``'s steps are runs in its directory (``<build>/reconcile``).

This module is also the one reader of everything a run leaves on disk, so
the console view (``BuildView``, ``lux watch``) and any other view see a
run the same way: a `Run` is one directory, its files and what they say
(`RunProgress`: every worker's status and the totals; `RunDescription`:
the whole of it), `Runs` the ones there are under a ``log_dir``, and
`LogTailer` reads new log lines. The run record, ``run.json``, is what the
driver knows and the workers' files do not -- the command, its
arguments, the driver's process, whether and how it finished
(`RunRecord`). Workers never write it.

What happens to a run is methods of these classes too: a new run's prefix
and the build guard on `Runs` (`free_prefix`, `refuse_while_building`), a
command's record started and finished on `RunRecord` (`for_command`,
`finish_from`), and a detached run's record finished by whoever saw it end
(`Run.finish_unfinished`).
"""

import glob
import json
import logging
import os
import re
import socket
import sys
import time
from datetime import datetime
from typing import Callable

from lux_pipeline.process.utils.io import write_json

__all__ = [
    "Progress",
    "null_progress",
    "estimated_records",
    "Sliced",
    "StatusWriter",
    "read_status",
    "DRIVER",
    "RUNNING_WINDOW",
    "PARENT_RUN_ENV",
    "RUN_EXTRA_ENV",
    "DRIVER_COMMANDS",
    "NOT_BUILDS",
    "DOWNLOAD",
    "RUN_DEPTH",
    "ensure_run_dir",
    "LogTailer",
    "RunProgress",
    "RunRecord",
    "Run",
    "RunDescription",
    "Runs",
    "pid_alive",
    "exit_state",
]

logger = logging.getLogger("lux_pipeline")

# A worker that has not reported done but wrote its status this recently is
# taken to be running; an older one was killed without reporting
RUNNING_WINDOW = 3600
# set by `lux build` and `lux update` in each step's environment: their own
# prefix, the parent the step's record names
PARENT_RUN_ENV = "LUX_PARENT_RUN"
# set by whoever starts a command to add fields to its run record, as JSON
# (the web UI's runner: {"web": true, "stdout": "<prefix>/stdout.log"})
RUN_EXTRA_ENV = "LUX_RUN_EXTRA"
# the commands that run other `lux` commands as their steps, and whose driver
# is running for as long as they are, between its steps too
DRIVER_COMMANDS = ("build", "update")
# the commands whose runs are not a build: a download writes only its
# source's dump files, which no build step reads (a load does: it refuses a
# source being downloaded, `Runs.refuse_while_downloading`), so a download
# runs beside a build, and a build or a guarded command beside a download
NOT_BUILDS = ("download",)
DOWNLOAD = "download"
# A worker's status file in a run's directory: <prefix>/w<n>.status
WORKER_STATUS_RE = re.compile(r"^w(?P<n>\d+)\.status$")
# How far below log_dir runs are looked for: a run, a build's step, and one
# more for a --prefix in a directory of its own under log_dir
RUN_DEPTH = 3
# the timestamp `Runs.default_prefix` puts at the end of a prefix
_STAMP_RE = re.compile(r"^(?P<command>.*)-(?P<stamp>\d{4}-\d{2}-\d{2}-\d{6})$")

# The contract every long-running component accepts: any callable taking
# these keyword arguments, all optional --
#   progress(advance=1 | total=n | completed=n | description=str | phase=str | done=bool | reset=bool)
Progress = Callable[..., None]


def null_progress(**kw):
    """The default listener: accepts everything, does nothing."""
    return None


def estimated_records(cache):
    """How many records `cache` holds, for a progress total: Postgres
    estimates, FsCache counts its files; ``0`` for a store without
    len_estimate (progress is advisory)."""
    est = getattr(cache, "len_estimate", None)
    return est() if est is not None else 0


# --------------------------------------------------------------- a run's files


def ensure_run_dir(path):
    """Make the directory a run's file `path` goes in (the run's own, made
    by its first writer). Never raises: a file the writer then cannot open
    fails there, as before."""
    d = os.path.dirname(path)
    if d:
        try:
            os.makedirs(d, exist_ok=True)
        except OSError:
            pass
    return path


# The driver's own log, beside the workers': ``<prefix>/driver.log``. What the
# driver does before, between and after its workers -- reconcile's identify,
# metatypes and write-refs tail, a one-shot command run under `lux build`
# -- used to go only to its stdout, so a watcher saw every worker done and
# then nothing for hours. `LogTailer` reads it as the worker named `DRIVER`.
DRIVER = "driver"


class StatusWriter:
    """A Progress callable that keeps running totals and, at most `throttle`
    seconds apart, atomically rewrites one small JSON file describing this
    worker.

    File content::

        {"worker": 3, "phase": "merge", "description": "ycba",
         "completed": 12345, "total": 98765, "updated": 1761234567.1,
         "done": false}

    `total` is ``None`` until the component reports one. The write goes to a
    ``.tmp`` name and is renamed into place, so a reader never sees half a
    file. Call `flush` on the way out: the throttle would otherwise drop the
    final state.
    """

    def __init__(self, path, worker, throttle=0.5):
        self.path = ensure_run_dir(path)
        self.worker = worker
        self.throttle = throttle
        self.phase = None
        self.description = None
        self.completed = 0
        self.total = None
        self.done = False
        self._last_write = float("-inf")

    def __call__(self, advance=0, total=None, completed=None, description=None,
                 phase=None, done=None, reset=False):
        if reset:
            # a second pass in the same worker (reconcile's references): the
            # first pass's finish() reported done and a total that no longer
            # applies, and total=None cannot clear one
            self.completed = 0
            self.total = None
            self.done = False
        if advance:
            self.completed += advance
        if completed is not None:
            self.completed = completed
        if total is not None:
            self.total = total
        if description is not None:
            self.description = description
        if phase is not None:
            self.phase = phase
        if done is not None:
            self.done = done
        now = time.monotonic()
        if now - self._last_write >= self.throttle:
            self._write(now)

    def flush(self):
        """Write now, ignoring the throttle."""
        self._write(time.monotonic())

    def state(self):
        return {
            "worker": self.worker,
            "phase": self.phase,
            "description": self.description,
            "completed": self.completed,
            "total": self.total,
            "updated": time.time(),
            "done": self.done,
        }

    def _write(self, now):
        self._last_write = now
        try:
            write_json(self.path, self.state())
        except OSError:
            # status must never be the thing that kills a worker
            pass


def read_status(path):
    """The dict a `StatusWriter` last wrote to `path`, or ``None``.

    Tolerant: a missing file, a torn write, or anything that is not a JSON
    object all read as ``None``. The writer renames into place so a torn
    file is rare, but a reader polling at the wrong moment must not crash.
    """
    try:
        with open(path) as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


# --------------------------------------------------------------- reading a run


class LogTailer:
    """Incrementally reads complete new lines from each worker's log file,
    and from the driver's (`Run.log_path`), whose lines come back as
    worker `DRIVER`. ``offsets`` (worker number or `DRIVER` -> byte
    offset) is where each file has been read to; set it to continue from
    where another reader stopped."""

    def __init__(self, prefix, workers, driver=True):
        self.prefix = prefix
        self.workers = workers
        self.driver = driver
        self.offsets = {}

    def _files(self):
        run = Run(self.prefix)
        for n in range(self.workers):
            yield n, run.log_path(n)
        if self.driver:
            yield DRIVER, run.log_path()

    def read_new_lines(self):
        """``[(worker, line)]`` for every complete line written since the
        last call. A worker may be mid-write, so only data up to the last
        newline is consumed."""
        if not self.prefix:
            return []
        lines = []
        for n, path in self._files():
            try:
                with open(path, "rb") as fh:
                    fh.seek(self.offsets.get(n, 0))
                    data = fh.read()
            except OSError:
                continue
            nl = data.rfind(b"\n")
            if nl == -1:
                continue
            self.offsets[n] = self.offsets.get(n, 0) + nl + 1
            for line in data[:nl].split(b"\n"):
                lines.append((n, line.decode("utf-8", errors="replace")))
        return lines


class RunProgress:
    """Every worker's status, and the all-workers numbers, of a run
    (`Run.progress`):

    * `workers`: ``{n: <status dict> | None}``
    * `labels`: ``{n: "ycba" | "references" | "running" | "waiting"}``
    * `seen`: how many have a status file
    * `done`: some do, and every worker's status says done
    * `completed`: added up over the visible workers
    * `total`: added up over the visible workers, or None while any has none

    The rules are the console view's (`cli._view.BuildView`, which renders
    from this): a worker with no status file yet is not done and has no
    total, and `done` asks every worker, hidden or not. `visible` is the set
    of worker numbers the totals cover (default: all); hidden workers are
    idle ones (`TaskManager.hide_idle_workers`)."""

    def __init__(self, workers, visible=None):
        self.workers = workers
        self.labels = {n: self.label(st) for n, st in workers.items()}
        there = [st for st in workers.values() if st is not None]
        self.seen = len(there)
        self.done = bool(there) and all(st is not None and st.get("done") for st in workers.values())
        shown = [st or {} for n, st in workers.items() if visible is None or n in visible]
        self.completed = sum(st.get("completed") or 0 for st in shown)
        totals = [st.get("total") for st in shown]
        self.total = sum(totals) if shown and all(t is not None for t in totals) else None

    @staticmethod
    def label(status):
        """What a worker is doing, as the console view labels it:
        ``description``, else ``phase``, else ``running``; ``waiting`` before
        its first status."""
        if status is None:
            return "waiting"
        return status.get("description") or status.get("phase") or "running"

    @property
    def updated(self):
        """When a worker last wrote its status, or None."""
        return max((st.get("updated") or 0 for st in self.workers.values() if st), default=None)


# --------------------------------------------------------------- the run record


def _write_json_atomic(path, data):
    ensure_run_dir(path)
    try:
        write_json(path, data)
    except (OSError, TypeError, ValueError) as e:
        # a record must never be the thing that fails a command
        logger.debug(f"could not write {path}: {e}")


class RunRecord:
    """What the driver of a run knows and its workers' files do not,
    written to ``<prefix>/run.json`` (atomically, like `StatusWriter`)::

        {"prefix", "command", "argv", "host", "pid", "engine", "workers",
         "visible_workers", "sources", "parent", "started", "finished",
         "exit", "error", ...extra}

    `start` stamps the process and the time; `update` changes fields
    (``lux build`` keeps its ``current`` phase and ``steps`` here);
    `finish` records the exit status (0, 1 for a failure, 130 for an
    interrupt) and, if given, the worker count the files show. A later
    `finish` overwrites an earlier one: the entry point re-finishes a run
    whose command failed after its workers succeeded. Never written by a
    worker, and not for one ``--my-worker`` slice of a larger run."""

    def __init__(self, prefix, command, argv, *, engine=None, workers=0, visible_workers=None,
                 sources=(), parent=None, extra=None):
        self.path = Run(prefix).record_path
        self.data = {
            "prefix": prefix,
            "command": command,
            "argv": list(argv),
            "host": socket.gethostname(),
            "pid": None,
            "engine": engine,
            "workers": workers,
            "visible_workers": list(visible_workers) if visible_workers is not None else None,
            "sources": list(sources),
            "parent": parent,
            "started": None,
            "finished": None,
            "exit": None,
            "error": None,
        }
        if extra:
            self.data.update(extra)

    def state(self):
        return dict(self.data)

    def start(self):
        self.data.update(pid=os.getpid(), started=time.time(), finished=None, exit=None, error=None)
        _write_json_atomic(self.path, self.data)
        return self

    def update(self, **fields):
        self.data.update(fields)
        _write_json_atomic(self.path, self.data)

    def finish(self, exit=0, error=None, workers=None):
        self.data.update(finished=time.time(), exit=exit, error=error)
        if workers:
            self.data["workers"] = workers
            vis = self.data.get("visible_workers")
            if vis is not None:
                self.data["visible_workers"] = [n for n in vis if n < workers]
        _write_json_atomic(self.path, self.data)

    @classmethod
    def for_command(cls, prefix, args, command=None, extra=None, **fields):
        """The record of the command `args` (its options, ``args.command``
        unless `command`) running at `prefix`, not yet started: the
        command line as typed, ``["lux", ...]`` (what `_entry.run` was
        given, kept as ``args.cli_argv``, else this process's arguments),
        the parent from ``LUX_PARENT_RUN`` unless `fields` name one, and
        the fields `extra_from_env` asks for under `extra`'s. `fields` are
        the record's other fields (``engine``, ``workers``, ...)."""
        argv = getattr(args, "cli_argv", None)
        if argv is None:
            argv = sys.argv[1:]
        fields.setdefault("parent", os.environ.get(PARENT_RUN_ENV) or None)
        return cls(prefix, command or args.command, ["lux", *argv],
                   extra={**cls.extra_from_env(), **(extra or {})}, **fields)

    @staticmethod
    def extra_from_env():
        """The fields `RUN_EXTRA_ENV` asks for, or ``{}`` (also for a value that
        is not a JSON object: a record must never fail a command)."""
        try:
            extra = json.loads(os.environ.get(RUN_EXTRA_ENV) or "{}")
        except ValueError:
            return {}
        return extra if isinstance(extra, dict) else {}

    @staticmethod
    def exit_code(exc):
        """The exit status a run ending in `exc` reports: 130 for an
        interrupt, a ``SystemExit``'s own code, 1 for anything else."""
        if isinstance(exc, KeyboardInterrupt):
            return 130
        if isinstance(exc, SystemExit):
            code = exc.code
            return code if isinstance(code, int) else (0 if code is None else 1)
        return 1

    def finish_from(self, exc=None):
        """Finish the record after its command ends, with `exc` the exception
        it ended in (None: success). The worker count is re-read from the
        status files under the record's prefix, since a manager may run
        fewer workers than it was given. Never raises."""
        try:
            prefix = self.data.get("prefix")
            workers = Run(prefix).count_workers() if prefix else 0
            if exc is None:
                self.finish(exit=0, workers=workers)
            else:
                error = "interrupted" if isinstance(exc, KeyboardInterrupt) else \
                    f"{type(exc).__name__}: {exc}"
                self.finish(exit=self.exit_code(exc), error=error, workers=workers)
        except Exception as e:  # the record must never be what fails a command
            logger.debug(f"could not finish the run record: {e}")


def pid_alive(pid):
    """Whether process `pid` exists on this machine."""
    if not pid:
        return False
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True        # someone else's process, but alive
    except (OSError, ValueError, OverflowError):
        return False
    return True


def exit_state(code):
    """0 finished; 130 (Ctrl-C) or a negative code (ended by a signal, as
    the web UI's cancel ends a run) interrupted; anything else failed."""
    if code == 0:
        return "finished"
    return "interrupted" if code == 130 or (isinstance(code, int) and code < 0) else "failed"


class Run:
    """A run: the directory ``<log_dir>/<command>-<timestamp>/`` (its
    `prefix`), the files in it and what they say. Each method reads the
    files as they are then; `describe` reads them once, for a view.
    A `worker` is its number, or `DRIVER`."""

    def __init__(self, prefix):
        self.prefix = prefix

    # --- its files ---------------------------------------------------------

    def _path(self, name):
        return os.path.join(self.prefix, name)

    @staticmethod
    def _name(worker):
        return DRIVER if worker == DRIVER else f"w{worker}"

    @property
    def record_path(self):
        """The driver's record of the run, ``run.json`` (`RunRecord`)."""
        return self._path("run.json")

    @property
    def stdout_path(self):
        """The output of a run started detached (``lux --background``, the
        web UI): ``stdout.log``."""
        return self._path("stdout.log")

    def status_path(self, worker):
        """Where a worker writes its status (`StatusWriter`): ``w<n>.status``."""
        return self._path(f"w{worker}.status")

    def log_path(self, worker=DRIVER):
        """A worker's log, ``w<n>.log``, or the driver's, ``driver.log``."""
        return self._path(f"{self._name(worker)}.log")

    def timing_path(self, worker=DRIVER):
        """PhaseTimer's reports (lux_pipeline.log.timing_logger),
        ``w<n>.timing`` or ``driver.timing`` (identify, run in the driver):
        beside the logs, not in them, so a person following a run reads what
        happened, not the share of each stage every minute."""
        return self._path(f"{self._name(worker)}.timing")

    def distance_path(self, worker):
        """Reconcile worker `worker`'s references dropped for being beyond
        ``max_distance``: ``w<n>.distance``, one ``dist<TAB>uri##qua<Class>``
        line each, for grepping after the run (not the log: there can be
        millions)."""
        return self._path(f"w{worker}.distance")

    def edits_path(self, worker):
        """Upload worker `worker`'s edits to Wikidata (`WikidataTransfer`):
        ``w<n>.edits``, a line each, the row then what was done."""
        return self._path(f"w{worker}.edits")

    def out_path(self, worker):
        """The output of one ``--my-worker`` slice started with ``lux
        --background``: ``w<n>.out``."""
        return self._path(f"w{worker}.out")

    @staticmethod
    def of_status_file(path):
        """``(prefix, worker)`` for a worker's status file, or None for
        anything else."""
        m = WORKER_STATUS_RE.match(os.path.basename(path))
        if m and os.path.dirname(path):
            return os.path.dirname(path), int(m.group("n"))
        return None

    def _worker_files(self, pattern="w*.status"):
        return glob.glob(os.path.join(glob.escape(self.prefix), pattern))

    # --- what they say -----------------------------------------------------

    def record(self):
        """The run's record, or ``None``; as tolerant as `read_status`."""
        return read_status(self.record_path)

    def count_workers(self):
        """How many worker status files the run has: the highest n + 1."""
        found = [self.of_status_file(fn) for fn in self._worker_files()]
        return max((n for _prefix, n in filter(None, found)), default=-1) + 1

    def finish_unfinished(self, exit, error=None):
        """Finish the run's record (``run.json``) as it is on disk now (the
        driver may have replaced the starter's), unless it is finished
        already: for whoever started a run detached and saw it end. True when
        it wrote."""
        data = self.record()
        if data is not None and data.get("exit") is not None:
            return False
        rec = RunRecord(self.prefix, (data or {}).get("command") or "?", (data or {}).get("argv") or [])
        if data:
            rec.data = dict(data)
        # the starter's record, never replaced by the driver's (`_background`)
        rec.data.pop("provisional", None)
        rec.finish(exit=exit, error=error, workers=self.count_workers())
        return True

    def exists(self):
        """Whether anything of the run is on disk: its record or a status
        file."""
        return os.path.exists(self.record_path) or self.count_workers() > 0

    def progress(self, workers=None, visible=None):
        """The `RunProgress` of `workers` workers: the number that will
        write files, when it is known; default, those that have
        (`count_workers`)."""
        workers = self.count_workers() if workers is None else workers
        return RunProgress({n: read_status(self.status_path(n)) for n in range(workers)}, visible)

    @staticmethod
    def state_of(record, progress, now=None, window=RUNNING_WINDOW):
        """``running``, ``finished``, ``failed``, ``interrupted``, ``killed``
        or ``unknown`` for a run, from its `record` and its workers'
        `progress` (`RunProgress`).

        With a record from this machine: its exit status once finished;
        while not, ``running`` if the driver's process is alive and
        ``killed`` if not (SIGKILL, the OOM killer, a closed terminal: no
        ``finally`` ran). Without one -- one ``lux --my-worker`` slice per
        process -- or from another machine: ``finished`` when every worker
        says done, ``running`` when some status was updated within `window`
        seconds, otherwise ``unknown``."""
        now = time.time() if now is None else now
        if record is not None:
            if record.get("exit") is not None:
                return exit_state(record["exit"])
            if record.get("host") in (None, socket.gethostname()):
                return "running" if pid_alive(record.get("pid")) else "killed"
        if progress.done:
            return "finished"
        if progress.updated is not None and now - progress.updated <= window:
            return "running"
        return "unknown"

    def describe(self, now=None):
        """The run as it is now, a `RunDescription`."""
        return RunDescription(self, now)

    def started(self, record):
        """When the run started: its record's start, else the timestamp in
        the prefix, else the oldest of its files' modification times."""
        if record and record.get("started"):
            return record["started"]
        m = _STAMP_RE.match(self.name)
        if m:
            try:
                return datetime.strptime(m.group("stamp"), "%Y-%m-%d-%H%M%S").timestamp()
            except ValueError:
                pass
        times = []
        for fn in self._worker_files("w*.*"):
            try:
                times.append(os.path.getmtime(fn))
            except OSError:
                pass
        return min(times) if times else None

    @property
    def name(self):
        return os.path.basename(os.path.normpath(self.prefix))


class RunDescription:
    """One run read from its record and its files, once: `prefix`,
    `command`, `state` (`Run.state_of`), `started`, `finished`, `exit`,
    `error`, `argv`, `parent`, `workers`, `visible_workers`, `record` (or
    None) and `progress` (`RunProgress`).

    The worker count is the status files' (`Run.count_workers`) once there
    are any, else the record's: a manager may run fewer workers than it was
    given (download, export, index-load, harvest phase 1) and a null engine
    runs one. A prefix with neither a record nor files describes a run with
    no workers in state ``unknown``."""

    def __init__(self, run, now=None):
        self.prefix = run.prefix
        self.record = run.record()
        r = self.record or {}
        self.workers = run.count_workers() or int(r.get("workers") or 0)
        self.visible_workers = r.get("visible_workers")
        visible = set(self.visible_workers) if self.visible_workers is not None else None
        self.progress = run.progress(self.workers, visible)
        m = _STAMP_RE.match(run.name)
        self.command = r.get("command") or (m.group("command") if m else run.name)
        self.state = run.state_of(self.record, self.progress, now)
        self.started = run.started(self.record)
        self.finished, self.exit, self.error = r.get("finished"), r.get("exit"), r.get("error")
        self.argv, self.parent = r.get("argv"), r.get("parent")

    @property
    def running(self):
        return self.state == "running"

    @property
    def current_step(self):
        """The step a ``lux build`` is on: the first of its record's
        ``steps`` not finished, or ``None`` (between steps, done, or not a
        build). A step is ``{"phase", "command", "argv", "prefix",
        "started", "finished", "exit"}``; its ``prefix`` is the run to
        follow (every step has one since the build gave the one-shot steps
        theirs)."""
        for step in (self.record or {}).get("steps") or []:
            if step.get("finished") is None:
                return step
        return None


class Runs:
    """The runs under a `log_dir`, looked for to `RUN_DEPTH` directories
    below it, so a build's steps too. None of any kind when `log_dir` is
    unset or missing."""

    def __init__(self, log_dir):
        self.log_dir = log_dir

    @classmethod
    def of(cls, cfgs):
        """The runs under `cfgs`'s ``log_dir`` (none when it has none)."""
        return cls(getattr(cfgs, "log_dir", None))

    def default_prefix(self, command):
        """``<log_dir>/<command>-<timestamp>``: the run's directory, where its
        record, the driver's log and every worker's status and log files go,
        and what `lux watch` needs to find them."""
        log_dir = self.log_dir or "."
        started = datetime.now().strftime("%Y-%m-%d-%H%M%S")
        return os.path.join(log_dir, f"{command or 'task'}-{started}")

    def free_prefix(self, command, taken=()):
        """`default_prefix`, with ``-2``, ``-3``... added while a run (or the
        output of one) is already there, or the name is in `taken`: two runs
        started in the same second never share a directory."""
        prefix = self.default_prefix(command)
        base, n = prefix, 1
        while os.path.exists(prefix) or prefix in taken:
            n += 1
            prefix = f"{base}-{n}"
        return prefix

    def _files(self, name):
        """Files called `name` (a glob) in the runs."""
        if not self.log_dir or not os.path.isdir(self.log_dir):
            return []
        base = glob.escape(self.log_dir)
        out = []
        for depth in range(1, RUN_DEPTH + 1):
            out.extend(glob.glob(os.path.join(base, *(["*"] * depth), name)))
        return out

    def records(self):
        """``(prefix, record)`` of every run that has a readable record."""
        for fn in self._files("run.json"):
            record = read_status(fn)
            if record:
                yield os.path.dirname(fn), record

    def describe(self, now=None):
        """The `RunDescription` of every run, newest first: each run
        directory with a ``run.json`` or any worker status file (a run
        started from a shell slice by slice has only those)."""
        prefixes = {os.path.dirname(fn) for fn in self._files("run.json")}
        prefixes.update(got[0] for got in map(Run.of_status_file, self._files("w*.status")) if got)
        out = [Run(prefix).describe(now) for prefix in prefixes]
        out.sort(key=lambda x: (x.started or 0, x.prefix), reverse=True)
        return out

    def unfinished_workers(self):
        """``[(path, status), ...]`` for every worker status file whose
        worker has not reported done, newest first.

        A worker that fails still reports done on the way out
        (`_run_worker`), so these are workers still running -- or killed
        outright (SIGKILL, the OOM killer), which no ``finally`` survives.
        ``status["updated"]`` tells the two apart. A file that cannot be
        read is skipped."""
        found = [(fn, read_status(fn)) for fn in self._files("w*.status")]
        out = [(fn, st) for fn, st in found if st is not None and not st.get("done")]
        out.sort(key=lambda x: x[1].get("updated") or 0, reverse=True)
        return out

    def drivers(self, commands, exclude=()):
        """``[(prefix, record)]``, newest first, for every run whose record
        names one of `commands` and is not finished, and whose driver is
        alive on this machine (`Run.state_of` ``running``): a ``lux build``
        or ``lux update`` between its steps has no worker of its own to see.
        A run whose prefix is in `exclude`, or whose driver is this process,
        is left out (a step of that run, a run asking about others)."""
        skip = {os.path.abspath(p) for p in exclude if p}
        out = [(prefix, rec) for prefix, rec in self.records()
               if os.path.abspath(prefix) not in skip and rec.get("command") in commands
               and rec.get("exit") is None and rec.get("pid") != os.getpid()
               and rec.get("host") in (None, socket.gethostname()) and pid_alive(rec.get("pid"))]
        out.sort(key=lambda x: x[1].get("started") or 0, reverse=True)
        return out

    def refuse_while_building(self, command, force=False, window=RUNNING_WINDOW, now=None):
        """Raise ``RuntimeError`` when a ``lux`` build looks to be running:
        some worker under ``<log_dir>`` has not reported done and updated its
        status within `window` seconds, or the driver of a ``lux build`` or a
        ``lux update`` (`DRIVER_COMMANDS`) is alive on this machine with its
        record unfinished (between its steps it has no workers): one helper,
        so a build refuses while an update runs and an update while a build
        does. The run this process is a step of (``LUX_PARENT_RUN``) and this
        process's own record do not count. ``force`` turns the refusal into a
        warning. Older unfinished workers are warned about (probably killed)
        and do not block. A run of a command in `NOT_BUILDS` (``lux
        download``) is not a build. Returns the running builds' prefixes.

        For the steps that must not overlap a phase: identify rewrites the map
        from whatever assertions exist, write-refs clears the queue the workers
        fill, and a new token mid-build splits one build across two. Only
        ``lux`` runs write status files, and only those under the log directory
        are seen: a run given a ``--prefix`` outside it is not.
        """
        now = time.time() if now is None else now
        running, stale = {}, {}
        runs = self
        commands = {}
        for fn, st in runs.unfinished_workers():
            got = Run.of_status_file(fn)
            prefix = got[0] if got else fn
            if got:
                if prefix not in commands:
                    commands[prefix] = (Run(prefix).record() or {}).get("command")
                if commands[prefix] in NOT_BUILDS:
                    continue
            age = now - (st.get("updated") or 0)
            group = running if age <= window else stale
            group.setdefault(prefix, []).append(age)

        def describe(builds):
            return "; ".join(f"{p}: {len(ages)} worker(s) not done, last update "
                             f"{int(min(ages) // 60)} min ago" for p, ages in builds.items())

        parent = os.environ.get(PARENT_RUN_ENV)
        drivers = [(p, rec) for p, rec in runs.drivers(DRIVER_COMMANDS, exclude=[parent])
                   # a step of a run that is a step itself (the parent's parent)
                   if not (parent and os.path.abspath(parent).startswith(os.path.abspath(p) + os.sep))]

        if stale:
            logger.warning(f"Unfinished workers with no update for over {window // 60} min, "
                           f"probably killed: {describe(stale)}")
        if running or drivers:
            parts = []
            if running:
                parts.append(f"a build is running ({describe(running)})")
            for p, rec in drivers:
                what = "an update" if rec.get("command") == "update" else "a build"
                parts.append(f"{what} is running ({p}: lux {rec.get('command')}, pid {rec.get('pid')})")
            msg = "; ".join(parts)
            if not force:
                raise RuntimeError(f"{msg}; not running {command} during it. "
                                   f"Wait for it to finish, or pass --force")
            logger.warning(f"{msg}; running {command} anyway (--force)")
        out = list(running)
        out.extend(p for p, _rec in drivers if p not in out)
        return out

    def refuse_while_downloading(self, sources, command, force=False):
        """Raise ``RuntimeError`` when a ``lux download`` of one of `sources` is
        running on this machine (its driver alive, its record unfinished:
        `drivers`): a download replaces the source's dump files, and the
        workers of a load beside it could read two versions of them. ``force``
        turns the refusal into a warning. Returns the downloads' prefixes.

        A download started after the load is not seen, and a slice of one
        started by hand (``--my-worker``, no run record) is not either."""
        wanted = set(sources)
        found = []
        for prefix, rec in self.drivers((DOWNLOAD,)):
            both = [s for s in rec.get("sources") or [] if s in wanted]
            if both:
                found.append((prefix, rec, both))
        if not found:
            return []
        msg = "; ".join(f"a download of {', '.join(both)} is running ({p}, pid {rec.get('pid')})"
                        for p, rec, both in found)
        if not force:
            raise RuntimeError(f"{msg}; not running {command} during it: its workers could read "
                               f"two versions of the dump. Wait for it to finish, or pass --force")
        logger.warning(f"{msg}; running {command} anyway (--force)")
        return [p for p, _rec, _both in found]


class Sliced:
    """Mixin for a component that works on one slice of a larger whole.

    `prepare` is called before `process`; the component then uses
    ``self.my_slice`` / ``self.max_slice`` to pick its share of the work and
    ``self.progress(...)`` to report on it. The caller that knows the whole
    count divides it (``len_estimate() // max_slice``); nothing here does.
    """

    my_slice = -1
    max_slice = -1
    progress = staticmethod(null_progress)

    def prepare(self, my_slice=-1, max_slice=-1, progress=null_progress):
        self.my_slice = my_slice
        self.max_slice = max_slice
        self.progress = progress
        return self
