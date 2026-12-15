"""Event logs: the frequent problems a build wants counted and looked
through, each kind in its own file, one JSON object a line.

`KINDS`:

* ``dates``: a date no parser could read (`mapper_utils.make_datetime`),
  or one dropped from a timespan;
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
(`summary_lines`). With no run (``lux show``, a test, an interactive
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

import ujson as json

logger = logging.getLogger("lux_pipeline")

KINDS = {
    "dates": "unparseable dates",
    "diffs": "different-from conflicts",
    "merges": "failed merges",
    "identity": "records without a usable YUID",
    "maps": "records or parts dropped in mapping",
    "exports": "records or fields not exported",
}

_loggers = {kind: logging.getLogger(f"lux_pipeline.{kind}") for kind in KINDS}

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
    """Report one event of `kind` (`KINDS`): `message` is the line a log
    would show, `fields` what a reader groups by (values JSON can hold)."""
    lg = _loggers[kind]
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


def events_path(prefix, kind, name):
    """``<prefix>/errors/<kind>-<name>.jsonl``: `name` ``w<n>`` or ``driver``."""
    return os.path.join(prefix, "errors", f"{kind}-{name}.jsonl")


def send_events_to(prefix, name=None):
    """Write each kind's events to `events_path` (`name` ``w<n>`` for a
    worker, ``driver``) and not to the log, whatever the run's log level;
    ``prefix`` None: no files, every event a warning in the log again.
    Replaces the files written to before."""
    for kind, lg in _loggers.items():
        for h in list(lg.handlers):
            lg.removeHandler(h)
            h.close()
        if not prefix:
            lg.propagate = True
            lg.setLevel(logging.NOTSET)
            continue
        path = events_path(prefix, kind, name)
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
        except OSError:
            pass
        lg.addHandler(EventFile(path, kind))
        lg.propagate = False
        lg.setLevel(logging.INFO)


def events_target(prefix, name):
    """Whether events already go to `prefix`'s files for `name`."""
    return all(any(getattr(h, "lux_event_file", None) == events_path(prefix, kind, name)
                   for h in lg.handlers)
               for kind, lg in _loggers.items())


def events_state():
    """What `send_events_to` changes, for `restore_events`."""
    return {kind: (list(lg.handlers), lg.propagate, lg.level) for kind, lg in _loggers.items()}


def restore_events(state):
    """Put the event loggers back as `events_state` found them, closing the
    files opened since."""
    for kind, lg in _loggers.items():
        handlers, propagate, level = state[kind]
        for h in list(lg.handlers):
            if h not in handlers:
                lg.removeHandler(h)
                h.close()
        for h in handlers:
            if h not in lg.handlers:
                lg.addHandler(h)
        lg.propagate = propagate
        lg.setLevel(level)


def counts():
    """``{kind: (count, path)}`` for each kind written to a file this run."""
    out = {}
    for kind, lg in _loggers.items():
        for h in lg.handlers:
            if isinstance(h, EventFile) and h.count:
                out[kind] = (h.count, h.lux_event_file)
    return out


def summary_lines(prefix=None):
    """One line a kind with events: how many, and the file (relative to
    `prefix` when it is under it)."""
    lines = []
    for kind, (n, path) in counts().items():
        shown = os.path.relpath(path, prefix) if prefix else path
        lines.append(f"{kind}: {n:,} {KINDS[kind]}, in {shown}")
    return lines
