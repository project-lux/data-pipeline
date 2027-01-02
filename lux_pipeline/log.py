"""The one logger every module in the package shares.

Use ``from lux_pipeline.log import logger`` or
``logging.getLogger("lux_pipeline")``; they are the same object.

`timing_logger` (``lux_pipeline.timing``) carries `PhaseTimer`'s reports:
rates, cpu, the share of each stage. A run sends it to its own file
(`send_timing_to`) so the run's log stays readable; otherwise it
propagates to ``lux_pipeline`` like any child logger.

`LoopProgress` logs how far a long batch loop has got.

`event` reports one of the frequent problems a build wants counted and
looked through, each kind in its own file, one JSON object a line.

The kinds of event (`EVENT_KINDS`):

* ``dates``: a date no parser could read (`mapper_utils.make_datetime`),
  or one dropped from a timespan, or a record of a class whose timespans
  `mapper_utils.validate_timespans` has no paths for;
* ``diffs``: different-from against a match: a reconciler's prediction
  refused because the record already has an equivalent the pairs store
  says is different (``blocked``), two equivalents already on a record that
  are different (``both_equivalent``), an equivalent different from the
  record itself (``own_id``);
* ``merges``: a merge that failed: properties the merger could not
  combine, the final transform raising or dropping a record, a reference
  that could not be built;
* ``identity``: a record merge cannot place: no YUID, a YUID with no
  members, one found only through its equivalents (``idmap_gap``), a
  member that reidentifies out of its cluster (``cluster_escape``), a
  cluster too big to merge whole (``oversized_cluster``);
* ``maps``: a record, or part of one, dropped while it was mapped: the
  mapper raising (with the file and line), a record that fails the
  schema, the merged mapper dropping one with no sane names, an image
  whose licence cannot be found, a link or geometry a mapper could not
  build;
* ``exports``: a merged record the MarkLogic or QLever mapper failed on
  (``record``: not exported), or a field it could not build (``field``).

`event(kind, message, **fields)` reports one. In a run with a prefix each
worker writes ``<prefix>/errors/<kind>-w<n>.jsonl`` (the driver
``<kind>-driver.jsonl``; `send_events_to`, called where the run's log
file is attached), not its log, which gets one line a kind at the end
(`event_summary`). With no run (``lux show``, a test, an interactive
session) an event is logged as a plain warning, as before.

Every line names the record being worked on when one is
(`about_record`: the acquirer as it maps, the reconciler, the merger and
the merged mapper set it; the innermost wins): ``source``, ``record``.
"""

import contextvars
import datetime
import functools
import logging
import os
import time

import ujson as json

from lux_pipeline.progress import Run, ensure_run_dir

logger = logging.getLogger("lux_pipeline")
timing_logger = logging.getLogger("lux_pipeline.timing")

EVENT_KINDS = {
    "dates": "unparseable dates",
    "diffs": "different-from conflicts",
    "merges": "failed merges",
    "identity": "records without a usable YUID",
    "maps": "records or parts dropped in mapping",
    "exports": "records or fields not exported",
}

_event_loggers = {kind: logging.getLogger(f"lux_pipeline.{kind}") for kind in EVENT_KINDS}


# --- where the reports and events go -----------------------------------------


def _send(lg, path, make):
    """Write logger `lg`'s records to the handler ``make(path)`` only,
    whatever the run's log level (they are INFO and up, and a run at
    ``--log ERROR`` still wants them); without a `path`, let them
    propagate to ``lux_pipeline`` again. Replaces the file it wrote to
    before. Returns the handler or None."""
    for h in list(lg.handlers):
        lg.removeHandler(h)
        h.close()
    if not path:
        lg.propagate = True
        lg.setLevel(logging.NOTSET)
        return None
    try:
        # a run's directory, made by whichever of its files comes first;
        # one that cannot be made fails on the first record
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    except OSError:
        pass
    handler = make(path)
    lg.addHandler(handler)
    lg.propagate = False
    lg.setLevel(logging.INFO)
    return handler


def logs_state():
    """What `send_timing_to` and `send_events_to` change, for
    `restore_logs`."""
    return {lg: (list(lg.handlers), lg.propagate, lg.level)
            for lg in (timing_logger, *_event_loggers.values())}


def restore_logs(state):
    """Put the loggers back as `logs_state` found them, closing the files
    opened since."""
    for lg, (handlers, propagate, level) in state.items():
        for h in list(lg.handlers):
            if h not in handlers:
                lg.removeHandler(h)
                h.close()
        for h in handlers:
            if h not in lg.handlers:
                lg.addHandler(h)
        lg.propagate = propagate
        lg.setLevel(level)


def timing_run_dir():
    """The run directory `timing_logger` writes to: the directory of the
    file `send_timing_to` gave it (``<prefix>/w<n>.timing`` in a worker,
    ``<prefix>/driver.timing`` in the driver), or None outside a run.
    PhaseTimer's JSON and profiles go there too (`timing.timing_out_dir`)."""
    for h in timing_logger.handlers:
        path = getattr(h, "lux_timing_file", None)
        if path:
            return os.path.dirname(path) or None
    return None


def _timing_file(path):
    handler = logging.FileHandler(path, delay=True)
    handler.setFormatter(logging.Formatter("%(asctime)s %(message)s", datefmt="%H:%M:%S"))
    handler.lux_timing_file = path
    return handler


def send_timing_to(path):
    """Write `timing_logger`'s records to `path` only; ``None``: no file,
    in the log again. Returns the handler or None."""
    return _send(timing_logger, path, _timing_file)


def events_path(prefix, kind, name):
    """``<prefix>/errors/<kind>-<name>.jsonl``: `name` ``w<n>`` or ``driver``."""
    return os.path.join(prefix, "errors", f"{kind}-{name}.jsonl")


def send_events_to(prefix, name=None):
    """Write each kind's events to `events_path` (`name` ``w<n>`` for a
    worker, ``driver``) and not to the log, whatever the run's log level;
    ``prefix`` None: no files, every event a warning in the log again.
    Replaces the files written to before."""
    for kind, lg in _event_loggers.items():
        _send(lg, prefix and events_path(prefix, kind, name),
              lambda path, kind=kind: EventFile(path, kind))


def events_target(prefix, name):
    """Whether events already go to `prefix`'s files for `name`."""
    return all(any(getattr(h, "lux_event_file", None) == events_path(prefix, kind, name)
                   for h in lg.handlers)
               for kind, lg in _event_loggers.items())


def _driver_log_handler(prefix, log_level="INFO"):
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


def send_driver_log_to(prefix, log_level="INFO"):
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
    handler = _driver_log_handler(prefix, log_level)
    lg.addHandler(handler)
    if lg.level == logging.NOTSET or lg.level > handler.level:
        lg.setLevel(handler.level)
    return handler


class LoopProgress:
    """Lines in the log for a long batch loop: its size when it starts, if
    known, how far it has got every `every` seconds, then how long it
    took. For the idmap's `expire_yuids`, whose deletes run for hours over
    tens of millions of rows. A loop with nothing to do logs nothing."""

    def __init__(self, what, total=None, every=60, clock=time.monotonic):
        self.what, self.total, self.every, self.clock = what, total, every, clock
        self.done_n = 0
        self.start = self.last = clock()
        if total:
            logger.info(f"{what}: {total:,} to go")

    def add(self, n, note=""):
        self.done_n += n
        now = self.clock()
        if now - self.last < self.every:
            return
        self.last = now
        rate = self.done_n / max(now - self.start, 1e-9)
        if self.total:
            left = (self.total - self.done_n) / rate if rate else 0
            where = (f"{self.done_n:,} of {self.total:,} "
                     f"({self.done_n / self.total:.0%}), {rate:,.0f}/s, "
                     f"about {left / 60:.0f} min left")
        else:
            where = f"{self.done_n:,} so far, {rate:,.0f}/s"
        logger.info(f"{self.what}: {where}" + (f"; {note}" if note else ""))

    def done(self, note=""):
        if not (self.total or self.done_n):
            return
        logger.info(f"{self.what}: finished in {self.clock() - self.start:.0f}s"
                    + (f"; {note}" if note else ""))


# --- once ------------------------------------------------------------------

_warned = set()


def warn_once(message, level="warning", key=None):
    """Log `message` as a warning (`level` ``error``: an error) once per
    process: several mappers in each of many workers find the same thing
    wrong. `key` says what makes it the same when its text may differ (the
    file it is about); without one, the message does."""
    key = message if key is None else key
    if key in _warned:
        return
    _warned.add(key)
    if level == "error":
        logger.error(message)
    else:
        logger.warning(message)


# --- events ----------------------------------------------------------------

# the record being mapped, reconciled or merged: {"source", "record"}
_record = contextvars.ContextVar("lux_event_record", default=None)


def current_record():
    """``{"source", "record"}`` of the record being worked on, or ``{}``."""
    return dict(_record.get() or {})


def enter_record(source, record):
    """Name the record being worked on; returns the token `leave_record`
    takes."""
    return _record.set({"source": source, "record": record})


def leave_record(token):
    _record.reset(token)


def about_record(describe):
    """A decorator: the method's events name the record
    ``describe(self, *args, **kwargs)`` returns as ``(source, record)``
    (None leaves the record named as it was). `describe` must not raise."""
    def wrap(fn):
        @functools.wraps(fn)
        def inner(self, *args, **kwargs):
            try:
                named = describe(self, *args, **kwargs)
            except Exception:
                named = None
            if not named:
                return fn(self, *args, **kwargs)
            token = enter_record(*named)
            try:
                return fn(self, *args, **kwargs)
            finally:
                leave_record(token)
        return inner
    return wrap


def event(kind, message, level=logging.WARNING, **fields):
    """Report one event of `kind` (`EVENT_KINDS`): `message` is the line a log
    would show, `fields` what a reader groups by (values JSON can hold)."""
    lg = _event_loggers[kind]
    if not lg.isEnabledFor(level):
        return
    data = current_record()
    data.update((k, v) for k, v in fields.items() if v is not None)
    lg.log(level, message, extra={"lux_event": data})


class EventFile(logging.FileHandler):
    """One kind's file: a JSON object a line, ``time``, ``level``,
    ``message``, the record and the event's fields; counts what it wrote."""

    def __init__(self, path, kind):
        super().__init__(path, delay=True, encoding="utf-8")
        self.kind = kind
        self.count = 0
        self.lux_event_file = path

    def format(self, record):
        line = {"time": datetime.datetime.fromtimestamp(record.created).isoformat(timespec="seconds"),
                "level": record.levelname, "message": record.getMessage()}
        line.update(getattr(record, "lux_event", None) or {})
        return json.dumps(line, ensure_ascii=False, escape_forward_slashes=False, default=str)

    def emit(self, record):
        self.count += 1
        super().emit(record)


def event_counts():
    """``{kind: (count, path)}`` for each kind written to a file this run."""
    out = {}
    for kind, lg in _event_loggers.items():
        for h in lg.handlers:
            if isinstance(h, EventFile) and h.count:
                out[kind] = (h.count, h.lux_event_file)
    return out


def event_summary(prefix=None):
    """One line a kind with events: how many, and the file (relative to
    `prefix` when it is under it)."""
    lines = []
    for kind, (n, path) in event_counts().items():
        shown = os.path.relpath(path, prefix) if prefix else path
        lines.append(f"{kind}: {n:,} {EVENT_KINDS[kind]}, in {shown}")
    return lines
