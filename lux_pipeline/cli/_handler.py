"""Base classes for `lux` commands.

A command is a module in `lux_pipeline.cli` with a `CommandHandler` class.
`_entry.main` builds it with the process's `Config` (or ``None`` for the few
commands that run before an installation exists) and calls
``process(args, rest)``.

`BaseHandler` is for commands that do one thing in this process (`help`,
`counts`, `clear`, ...). `CommandHandler` is for the phase commands: it
resolves the sources, builds the command's manager (`make_manager`) and
runs it under an engine with the console view watching.
"""

import logging
import os
import subprocess
import sys
import time
from argparse import ArgumentParser
from datetime import datetime

# RUNNING_WINDOW: a worker that has not reported done but wrote its status
# this recently is taken to be running; an older one was killed without
# reporting. Defined with the other readers of a run's files.
from lux_pipeline.config_schema import SOURCE_TYPES
from lux_pipeline.log import events_target, send_events_to, send_timing_to, timing_logger
from lux_pipeline.progress import (PARENT_RUN_ENV, RUNNING_WINDOW, Run, RunRecord, Runs,
                                   ensure_run_dir)

logger = logging.getLogger("lux_pipeline")

# set by whoever starts a command to add fields to its run record, as JSON
# (the web UI's runner: {"web": true, "stdout": "<prefix>/stdout.log"})
RUN_EXTRA_ENV = "LUX_RUN_EXTRA"


def run_extra():
    """The fields `RUN_EXTRA_ENV` asks for, or ``{}`` (also for a value that
    is not a JSON object: a record must never fail a command)."""
    import json
    try:
        extra = json.loads(os.environ.get(RUN_EXTRA_ENV) or "{}")
    except ValueError:
        return {}
    return extra if isinstance(extra, dict) else {}


def default_prefix(cfgs, command):
    """``<log_dir>/<command>-<timestamp>``: the run's directory, where its
    record, the driver's log and every worker's status and log files go,
    and what `lux watch` needs to find them."""
    log_dir = getattr(cfgs, "log_dir", None) or "."
    started = datetime.now().strftime("%Y-%m-%d-%H%M%S")
    return os.path.join(log_dir, f"{command or 'task'}-{started}")


def free_prefix(cfgs, command, taken=()):
    """`default_prefix`, with ``-2``, ``-3``... added while a run (or the
    output of one) is already there, or the name is in `taken`: two runs
    started in the same second never share a directory."""
    prefix = default_prefix(cfgs, command)
    base, n = prefix, 1
    while os.path.exists(prefix) or prefix in taken:
        n += 1
        prefix = f"{base}-{n}"
    return prefix


def lux_argv(python=None):
    """The command line that runs `lux` in a child process (a build's steps,
    a ``--background`` run, a run the web UI starts). ``-P``: the child's
    ``sys.path`` does not begin with the current directory, as ``python -m``
    alone would make it, so an ``argparse.py`` (or any module name) another
    user left in a directory the operator runs `lux` from is never imported."""
    return [python or sys.executable, "-P", "-m", "lux_pipeline.cli._entry"]


def start_detached(argv, out, env=None, cwd=None):
    """Start `argv` as a process that outlives this one, as ``nohup ... &``
    would: in a session of its own (no controlling terminal, so closing
    the terminal sends it no SIGHUP, and its pid is its process group, so
    ``kill -- -<pid>`` stops its workers too), stdin from ``/dev/null``,
    stdout and stderr appended to `out` (its directory made: a run's
    output is the first of its files). Returns the `subprocess.Popen`."""
    with open(ensure_run_dir(out), "ab") as fh:
        return subprocess.Popen(argv, stdout=fh, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                start_new_session=True, env=env, cwd=cwd)


def last_lines(path, n=1, limit=4096):
    """The last `n` non-empty lines of a file (from its last `limit`
    bytes), for a failed run's error; ``[]`` when there are none."""
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - limit))
            lines = [l.strip() for l in fh.read().decode("utf-8", "replace").splitlines() if l.strip()]
    except OSError:
        return []
    return lines[-n:]


def last_line(path, limit=4096):
    """The last non-empty line of a file, or None."""
    lines = last_lines(path, 1, limit)
    return lines[-1] if lines else None


def finish_file(prefix, exit, error=None):
    """Finish the run's record (``run.json``) as it is on disk now (the
    driver may have replaced the starter's), unless it is finished
    already: for whoever started a run detached and saw it end. True when
    it wrote."""
    data = Run(prefix).record()
    if data is not None and data.get("exit") is not None:
        return False
    rec = RunRecord(prefix, (data or {}).get("command") or "?", (data or {}).get("argv") or [])
    if data:
        rec.data = dict(data)
    # the starter's record, never replaced by the driver's (`_background`)
    rec.data.pop("provisional", None)
    rec.finish(exit=exit, error=error, workers=Run(prefix).count_workers())
    return True


# the commands that run other `lux` commands as their steps, and whose driver
# is running for as long as they are, between its steps too
DRIVER_COMMANDS = ("build", "update")

# the commands whose runs are not a build: a download writes only its
# source's dump files, which no build step reads (a load does: it refuses a
# source being downloaded, `refuse_while_downloading`), so a download runs
# beside a build, and a build or a guarded command beside a download
NOT_BUILDS = ("download",)
DOWNLOAD = "download"


def refuse_while_building(cfgs, command, force=False, window=RUNNING_WINDOW, now=None):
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
    runs = Runs(getattr(cfgs, "log_dir", None))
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


def refuse_while_downloading(cfgs, sources, command, force=False):
    """Raise ``RuntimeError`` when a ``lux download`` of one of `sources` is
    running on this machine (its driver alive, its record unfinished:
    `Runs.drivers`): a download replaces the source's dump files, and the
    workers of a load beside it could read two versions of them. ``force``
    turns the refusal into a warning. Returns the downloads' prefixes.

    A download started after the load is not seen, and a slice of one
    started by hand (``--my-worker``, no run record) is not either."""
    wanted = set(sources)
    found = []
    for prefix, rec in Runs(getattr(cfgs, "log_dir", None)).drivers((DOWNLOAD,)):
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


def command_argv(args):
    """The command line as typed, ``["lux", ...]``: what `_entry.run` was
    given (it keeps it as ``args.cli_argv``), else this process's
    arguments."""
    argv = getattr(args, "cli_argv", None)
    if argv is None:
        argv = sys.argv[1:]
    return ["lux", *argv]


def exit_code(exc):
    """The exit status a run ending in `exc` reports: 130 for an
    interrupt, a ``SystemExit``'s own code, 1 for anything else."""
    if isinstance(exc, KeyboardInterrupt):
        return 130
    if isinstance(exc, SystemExit):
        code = exc.code
        return code if isinstance(code, int) else (0 if code is None else 1)
    return 1


def finish_record(record, exc=None, prefix=None):
    """Finish a run record after its command ends, with `exc` the exception
    it ended in (None: success). The worker count is re-read from the
    status files under `prefix`, since a manager may run fewer workers than
    it was given. Never raises."""
    if record is None:
        return
    try:
        workers = Run(prefix).count_workers() if prefix else 0
        if exc is None:
            record.finish(exit=0, workers=workers)
        else:
            error = "interrupted" if isinstance(exc, KeyboardInterrupt) else \
                f"{type(exc).__name__}: {exc}"
            record.finish(exit=exit_code(exc), error=error, workers=workers)
    except Exception as e:  # the record must never be what fails a command
        logger.debug(f"could not finish the run record: {e}")


def driver_log_handler(prefix, log_level="INFO"):
    """A file handler on the driver's log, ``<prefix>/driver.log``, in the
    workers' line format (time, level, message) so every reader of a
    run's logs parses it the same way. Opened on the first line."""
    lvl = (log_level or "INFO").upper()
    if not hasattr(logging, lvl):
        lvl = "INFO"
    handler = logging.FileHandler(ensure_run_dir(Run(prefix).log_path()), delay=True)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-8s %(message)s",
                                           datefmt="%H:%M:%S"))
    handler.setLevel(getattr(logging, lvl))
    # so the console view leaves it in place when it takes the handlers
    # over, and so this can find it again
    handler.lux_driver_log = prefix
    return handler


def ensure_driver_log(prefix, log_level="INFO"):
    """Send this process's ``lux_pipeline`` log to ``<prefix>/driver.log`` as
    well as wherever it goes already: the driver's side of a run, which
    `lux watch` and the web UI tail beside the workers' files; and
    PhaseTimer's reports (identify's, in the driver) to ``driver.timing``
    only, and the event logs to ``errors/<kind>-driver.jsonl``
    (`send_events_to`). Idempotent per prefix. Returns the handler, or ``None`` without
    a prefix."""
    if not prefix:
        return None
    timing = Run(prefix).timing_path()
    if not any(getattr(h, "lux_timing_file", None) == timing for h in timing_logger.handlers):
        send_timing_to(timing)
    if not events_target(prefix, "driver"):
        send_events_to(prefix, "driver")
    lg = logging.getLogger("lux_pipeline")
    for h in lg.handlers:
        if getattr(h, "lux_driver_log", None) == prefix:
            return h
    handler = driver_log_handler(prefix, log_level)
    lg.addHandler(handler)
    if lg.level == logging.NOTSET or lg.level > handler.level:
        lg.setLevel(handler.level)
    return handler


def add_profile_arg(ap):
    """``--profile`` for the phase commands; see `enable_profiling`."""
    ap.add_argument("--profile", action="store_true",
                    help="Profile every worker with cProfile (as LUX_PROFILE=1): "
                         "profile-<phase>-<slice>.prof beside the timing JSON in the run's directory; "
                         "read with lux timing-report --profile")


def enable_profiling(args):
    """``--profile`` sets ``LUX_PROFILE=1`` in this process, which the
    workers it starts inherit, and every PhaseTimer reads it. The phase
    functions take no parameter for it."""
    if getattr(args, "profile", False):
        os.environ["LUX_PROFILE"] = "1"


class BaseHandler:
    # False for a command that does not need the pipeline configuration at
    # all (entry then passes cfgs=None without trying to load one)
    needs_configs = True
    # Given --prefix, a command logs to <prefix>/driver.log and (unless it writes
    # its own record: the worker commands, lux build) entry writes
    # <prefix>/run.json for it, so a one-shot step of a build -- sheets,
    # identify by hand, portal -- is a run `lux watch` and the web UI can
    # follow like any other. False for the commands that take the option
    # to mean something else (watch) or are not runs (serve, help).
    uses_prefix = True
    own_record = False
    # True: the command is always a run with a directory of its own, given
    # `default_prefix` when no --prefix is (`_entry.run`): its reports go
    # there, never to the working directory (`lux identify`)
    always_a_run = False

    def __init__(self, cfgs):
        self.configs = cfgs
        self.default_source = "all"
        # the RunRecord of this run, if the command writes one (the worker
        # commands and `lux build`); entry.run finishes it again if the
        # command fails after its own finish
        self.run_record = None
        self.run_prefix = None

    def add_args(self, ap):
        """Add this command's own options to `ap` (an ArgumentParser)."""
        return None

    def resolve_sources(self, args):
        """The source names this run covers, from ``--source``.

        ``all`` is every internal and external source; ``internal``,
        ``external`` and ``results`` are that group; anything else is a
        comma-separated list of names. An unknown name raises ``ValueError``
        naming it.
        """
        cfgs = self.configs
        which = args.source or self.default_source
        if which == "all":
            return [*cfgs.internal.keys(), *cfgs.external.keys()]
        if which in SOURCE_TYPES:
            return list(getattr(cfgs, which).keys())
        names = [s.strip() for s in which.split(",") if s.strip()]
        known = set(cfgs.internal) | set(cfgs.external) | set(cfgs.results)
        for n in names:
            if n not in known:
                raise ValueError(f"Unknown source: {n}")
        return names

    def process(self, args, rest):
        # Always parse: a command may have options with defaults even when
        # nothing was passed on the command line
        ap = ArgumentParser(prog=f"lux {getattr(args, 'command', '')}".strip())
        self.add_args(ap)
        ap.parse_args(rest, namespace=args)


class CommandHandler(BaseHandler):
    # start_record writes the run's record itself: it knows the manager
    own_record = True

    def __init__(self, cfgs):
        super().__init__(cfgs)
        # {manager keyword: args attribute}; managers read their own options
        # from `args` in __init__, this is only for the record
        self.extra_args = {}

    def make_manager(self, workers, args):
        """Build the manager that runs this command's phase over `workers`
        workers. Every worker command overrides this."""
        raise NotImplementedError(f"{type(self).__name__} has no manager yet")

    def start_record(self, prefix, args, manager, workers):
        """Write ``<prefix>/run.json`` for this run and return its `RunRecord`;
        ``None`` for one ``--my-worker`` slice of a larger run, which is one
        of many processes sharing the prefix (each slice would overwrite
        the others' record). Never raises."""
        if getattr(args, "my_worker", -1) > -1:
            return None
        try:
            hidden = set()
            if getattr(manager, "hide_idle_workers", False):
                hidden = set(range(len(manager.sources), workers))
            # the null engine runs worker 0 only; otherwise the manager's
            # count, which RunDescription replaces by the status files' once
            # there are any (some managers run fewer than they were given)
            planned = 1 if args.engine == "null" else max(1, int(manager.max_workers))
            names = []
            for s in manager.sources:
                name = s[1] if isinstance(s, (tuple, list)) else s
                if name not in names:
                    names.append(name)
            record = RunRecord(prefix, args.command, command_argv(args), engine=args.engine,
                               workers=planned,
                               visible_workers=[n for n in range(planned) if n not in hidden],
                               sources=names, parent=os.environ.get(PARENT_RUN_ENV) or None,
                               extra=run_extra())
            return record.start()
        except Exception as e:
            logger.debug(f"could not write the run record for {prefix}: {e}")
            return None

    def make_view(self, prefix, workers, args):
        """The console view for a build, or ``None`` for plain output."""
        from lux_pipeline.cli._view import BuildView
        return BuildView(prefix, workers, getattr(args, "log", "INFO"))

    def process(self, args, rest):
        super().process(args, rest)
        wks = args.max_workers if args.max_workers > 0 else self.configs.max_workers
        sources = self.resolve_sources(args)
        prefix = args.prefix or default_prefix(self.configs, args.command)

        try:
            manager = self.make_manager(wks, args)
        except NotImplementedError:
            # a command with no manager (every worker command has one):
            # report what would run
            print(f"{args.command}: {len(sources)} source(s) over {wks} worker(s), "
                  f"engine {args.engine}: {', '.join(sources)}")
            return None

        for s in sources:
            manager.prepare_single(s)

        # <prefix>/run.json: the command, its options and its outcome, beside the
        # workers' status and log files (lux_pipeline.progress.Runs);
        # <prefix>/driver.log: what this process logs before, between and after
        # the workers (a defaulted prefix: entry attached one given)
        self.run_prefix = prefix
        ensure_driver_log(prefix, getattr(args, "log", "INFO"))
        self.run_record = self.start_record(prefix, args, manager, wks)
        try:
            view = None if args.no_ui else self.make_view(prefix, wks, args)
            if view is None:
                manager.process(args.engine, prefix, None)
            else:
                if getattr(manager, "hide_idle_workers", False):
                    for n in range(len(manager.sources), wks):
                        view.set_visible(n, False)
                with view:
                    manager.process(args.engine, prefix, view)
        except BaseException as e:
            finish_record(self.run_record, e, prefix)
            raise
        finish_record(self.run_record, None, prefix)
        # so a build can be re-attached with `lux watch`
        print(f"status/log prefix: {prefix}")
        return manager
