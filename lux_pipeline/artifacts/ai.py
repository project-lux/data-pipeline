"""AI results as artifacts (docs/ai-artifacts.md): the core.

AI processing runs outside the pipeline, in chai-engine. Its results for
LUX are rows of chai's Postgres that follow the contract (docs/ai-artifacts.md,
C1-C6): each has a ``lux`` block naming its `subject` (a source record's
canonical URI), `task` and `version`, and chai gives LUX the ``lux_results``
view of them. One AI artifact is one task: `AiResults`, the same generator
for every task, copies the task's current values into one LMDB file keyed
by subject. What a value means and what the pipeline does with it is a
processor (`AiProcessor`, the record's ``processorClass``); without one the
values are collected and shown (`lux show`), and nothing changes in records.

The file (`AiStore` reads it) has three databases:

* ``values``: subject -> zlib JSON ``[{"id": chai id, "value": ...}, ...]``,
  the subject's current values in the order chai made them;
* ``ids``: chai id -> subject, so a correction or a rejection naming an id
  finds the entry it is about;
* ``meta``: ``b"store"`` -> JSON: the task, what the values were taken on
  (`basis`), chai's clock at the last pull (`clock`), the counts, and the
  rows left out (`LEFT_OUT_KEPT` of them, and counts by reason).

"Current" is: successful, not replaced by a later row's ``previous_id``, not
flagged ``rejected``, and a value (a row replacing another with ``value``
null is a retraction: it drops what it replaces and adds nothing).

The first make is a full pull (`full_pull`): every current row of the task,
sorted by subject in byte order by Postgres (``COLLATE "C"``), so the LMDB is
written in key order. Every later make is an update (`update`): the
published file is copied, the rows chai made since the last pull's clock
(less `OVERLAP`, so a row committed late is not missed) and the rejections
flagged since are applied, and the copy is published. Applying is
idempotent. A full pull is made again when `basis` changes (the record's
``task``, ``versions`` or ``valueSchema``) or on request (``lux artifact
--type NAME --full``: the generator's ``params["full"]``).

A machine that cannot reach chai, and the end of a project (chai's frozen
final dump), make it from a file instead: ``lux artifact --type NAME --read
FILE``, a JSONL dump of the view's rows (`DumpSource`), read whole as a
full pull. One made from a dump is made again from the same file (still
there, by its path) and never from chai until ``--full``; its staleness is
the dump gone or changed.

Rows that break the contract are left out, counted by reason (`REASONS`) in
the manifest entry's ``from`` and listed in ``left_out``, so a broken
workflow shows in ``lux artifact``; an update keeps the earlier pulls' left
out rows until a full pull.

The connection string is a machine setting, never configuration: the
record's ``chai`` names the variable (default ``LUX_CHAI_DSN``, a libpq
connection string or ``postgresql://`` URL), set in the ``.env``. LUX's
user on chai's database should be read only; every query here runs in a
read-only transaction.
"""

import datetime
import gzip
import json
import logging
import os
import re
import shutil
import zlib

import lmdb

from .base import ArtifactError, ArtifactGenerator
from lux_pipeline.process.utils.io import md5_file

logger = logging.getLogger("lux_pipeline")

# the machine setting a record's ``chai`` names when it names none
DEFAULT_SETTING = "LUX_CHAI_DSN"
# a task's name (C2)
TASK_PATTERN = re.compile(r"^[a-z0-9_]+$")
# an update re-reads this much before the last pull's clock
OVERLAP = datetime.timedelta(hours=1)
# the databases of the file
VALUES_DB = b"values"
IDS_DB = b"ids"
META_DB = b"meta"
META_KEY = b"store"
# the left out rows kept in the file's meta (the counts by reason are all)
LEFT_OUT_KEPT = 1000
# why a row is left out (docs/ai-artifacts.md, "Rows LUX leaves out")
REASONS = ("subject_is_yuid", "subject_not_a_record", "subject_not_canonical", "version",
           "empty", "schema")
# rows written to the file in one transaction
BATCH = 20000
# how long `changed` waits for chai before saying nothing
CHANGED_TIMEOUT = 5


def _now():
    return datetime.datetime.now(datetime.timezone.utc)


def _iso(when):
    return when.isoformat() if when else None


def _parse(text):
    if not text:
        return None
    try:
        when = datetime.datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return None
    return when if when.tzinfo else when.replace(tzinfo=datetime.timezone.utc)


def _pack(value):
    return zlib.compress(json.dumps(value, separators=(",", ":"), ensure_ascii=False)
                         .encode("utf-8"))


def _unpack(data):
    return json.loads(zlib.decompress(data))


def _json(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True).encode("utf-8")


# --- chai -------------------------------------------------------------------------------------

class ChaiSource:
    """chai's ``lux_results`` view (C1) for one task, read in one read-only,
    repeatable-read transaction: ``with ChaiSource(dsn, task) as chai:``,
    then `clock` (chai's time when the transaction began) and the queries.
    Each row is a dict of the view's columns. Tests replace it with a stub
    of the same methods."""

    def __init__(self, dsn, task, connect_timeout=30):
        self.dsn = dsn
        self.task = task
        self.connect_timeout = connect_timeout
        self.conn = None
        self.clock = None

    def __enter__(self):
        import psycopg2
        import psycopg2.extensions
        self.conn = psycopg2.connect(self.dsn, connect_timeout=self.connect_timeout)
        self.conn.set_session(isolation_level=psycopg2.extensions.ISOLATION_LEVEL_REPEATABLE_READ,
                              readonly=True)
        with self.conn.cursor() as cur:
            cur.execute("SELECT now()")
            self.clock = cur.fetchone()[0]
        return self

    def __exit__(self, *exc):
        if self.conn is not None:
            self.conn.rollback()
            self.conn.close()
            self.conn = None
        return False

    def _rows(self, sql, args, name):
        from psycopg2.extras import RealDictCursor
        # a named cursor streams: a full pull can be millions of rows
        with self.conn.cursor(name=name, cursor_factory=RealDictCursor) as cur:
            cur.itersize = 10000
            cur.execute(sql, args)
            for row in cur:
                yield dict(row)

    def current(self):
        """Every current row of the task (a retraction row included: the
        caller skips it), by subject in byte order, then as chai made them."""
        return self._rows(
            "SELECT id::text AS id, subject, version, value, previous_id::text AS previous_id "
            "FROM lux_results WHERE task = %s AND was_successful AND NOT superseded "
            "AND rejected_at IS NULL ORDER BY subject COLLATE \"C\", created, id",
            (self.task,), "lux_current")

    def changes(self, since):
        """Every row of the task made after `since`, as chai made them, with
        whether each is current now (``superseded``, ``rejected_at``)."""
        return self._rows(
            "SELECT id::text AS id, subject, version, value, previous_id::text AS previous_id, "
            "was_successful, superseded, rejected_at, created FROM lux_results "
            "WHERE task = %s AND created > %s ORDER BY created, id",
            (self.task, since), "lux_changes")

    def rejected(self, since):
        """The ids of the task's rows flagged rejected after `since`."""
        with self.conn.cursor() as cur:
            cur.execute("SELECT id::text FROM lux_results WHERE task = %s AND rejected_at > %s",
                        (self.task, since))
            return [r[0] for r in cur.fetchall()]

    def newer(self, since):
        """Whether chai has a row of the task, or a rejection, after `since`."""
        with self.conn.cursor() as cur:
            cur.execute("SELECT EXISTS (SELECT 1 FROM lux_results WHERE task = %s AND "
                        "(created > %s OR rejected_at > %s))", (self.task, since, since))
            return bool(cur.fetchone()[0])


class DumpSource:
    """A JSONL file of chai's ``lux_results`` rows (`.jsonl` or `.jsonl.gz`),
    as `ChaiSource` gives them: the frozen dump chai exports at the end of
    a project, or a copy for a machine that cannot reach chai, made with

        psql -At -o links.jsonl -c "SELECT row_to_json(r) FROM lux_results r
            WHERE task = 'links' ORDER BY created, id"

    (not ``\\copy``: COPY's text format escapes the JSON's backslashes)

    Only `current` (a full pull): its rows are read whole and sorted. A row
    of another task is skipped; ``superseded`` and ``rejected_at``, when the
    dump has no such columns, are worked out from the dump's own rows
    (``previous_id``) and taken as none. `clock` is the newest ``created``
    or ``rejected_at`` in it."""

    def __init__(self, path, task):
        self.path = path
        self.task = task
        self.clock = None
        self.rows = None

    def __enter__(self):
        rows = []
        opener = gzip.open if str(self.path).endswith(".gz") else open
        with opener(self.path, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except ValueError as e:
                    raise ArtifactError(f"{self.path}: a line is not JSON ({e}): {line[:80]}")
                if not isinstance(row, dict):
                    raise ArtifactError(f"{self.path}: a line is not a JSON object: {line[:80]}")
                if row.get("task", self.task) != self.task:
                    continue
                row["id"] = str(row.get("id"))
                rows.append(row)
        replaced = {str(r["previous_id"]) for r in rows if r.get("previous_id")}
        times = [t for r in rows for t in (_parse(r.get("created")), _parse(r.get("rejected_at")))
                 if t]
        self.clock = max(times) if times else None
        oldest = datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)
        self.rows = sorted(
            (r for r in rows
             if r.get("was_successful", True)
             and not (r["superseded"] if "superseded" in r else r["id"] in replaced)
             and not r.get("rejected_at")),
            key=lambda r: (str(r.get("subject")).encode("utf-8"),
                           _parse(r.get("created")) or oldest, r["id"]))
        return self

    def __exit__(self, *exc):
        self.rows = None
        return False

    def current(self):
        return iter(self.rows)


# --- the file -----------------------------------------------------------------------------------

def open_env(path, readonly=False, map_size=None):
    """The LMDB environment of an AI artifact's file (one file, no lock file)."""
    if readonly:
        return lmdb.open(path, subdir=False, readonly=True, lock=False, readahead=False,
                         max_dbs=3)
    return lmdb.open(path, subdir=False, lock=False, max_dbs=3, metasync=False, sync=False,
                     map_size=map_size or (1 << 30))


def read_meta(env):
    with env.begin() as txn:
        data = txn.get(META_KEY, db=env.open_db(META_DB, txn=txn))
    return json.loads(data) if data else {}


class AiStore:
    """An AI artifact's file, read only, opened on first use: `get` a
    subject's values, `get_many`, `items` in key order, `subject_of` a chai
    id, `meta`."""

    def __init__(self, path):
        self.path = path
        self.env = None

    def open(self):
        if self.env is None:
            if not os.path.isfile(self.path):
                raise ArtifactError(f"{self.path} does not exist")
            self.env = open_env(self.path, readonly=True)
            self.values = self.env.open_db(VALUES_DB, create=False)
            self.ids = self.env.open_db(IDS_DB, create=False)
        return self

    def close(self):
        if self.env is not None:
            self.env.close()
            self.env = None

    def _key(self, subject):
        k = subject.encode("utf-8")
        return k if len(k) <= self.env.max_key_size() else None

    def get(self, subject):
        """``[{"id", "value"}]`` of `subject`, ``[]`` when it has none."""
        self.open()
        k = self._key(subject)
        if k is None:
            return []
        with self.env.begin(db=self.values) as txn:
            data = txn.get(k)
        return _unpack(data) if data else []

    def get_many(self, subjects):
        """``{subject: [{"id", "value"}]}`` for those of `subjects` it has."""
        self.open()
        keys = sorted({k for k in (self._key(s) for s in subjects) if k})
        with self.env.begin(db=self.values) as txn, txn.cursor() as cur:
            return {k.decode("utf-8"): _unpack(v) for k, v in cur.getmulti(keys)}

    def items(self):
        """Every ``(subject, values)`` in key order."""
        self.open()
        with self.env.begin(db=self.values) as txn, txn.cursor() as cur:
            for k, v in cur:
                yield k.decode("utf-8"), _unpack(v)

    def subject_of(self, chai_id):
        self.open()
        with self.env.begin(db=self.ids) as txn:
            data = txn.get(chai_id.encode("ascii"))
        return data.decode("utf-8") if data else None

    def meta(self):
        self.open()
        return read_meta(self.env)

    def __len__(self):
        self.open()
        with self.env.begin() as txn:
            return txn.stat(self.values)["entries"]


class _Writer:
    """Changes to an AI artifact's file in one write transaction, the map
    grown as it fills (`run` replays `fn` from the start on a full map)."""

    def __init__(self, path):
        self.path = path

    def run(self, fn, map_size=None):
        size = map_size or max(1 << 30, 2 * os.path.getsize(self.path)
                               if os.path.exists(self.path) else 0)
        for _ in range(12):
            env = open_env(self.path, map_size=size)
            try:
                self.values = env.open_db(VALUES_DB)
                self.ids = env.open_db(IDS_DB)
                self.meta_db = env.open_db(META_DB)
                with env.begin(write=True) as txn:
                    self.txn = txn
                    result = fn(self)
                env.sync(True)
                return result
            except lmdb.MapFullError:
                size *= 2
            finally:
                self.txn = None
                env.close()
        raise ArtifactError(f"{self.path}: did not fit in {size:,} bytes")

    def get(self, subject):
        data = self.txn.get(subject.encode("utf-8"), db=self.values)
        return _unpack(data) if data else []

    def put(self, subject, values):
        k = subject.encode("utf-8")
        if values:
            self.txn.put(k, _pack(values), db=self.values)
        else:
            self.txn.delete(k, db=self.values)

    def subject_of(self, chai_id):
        data = self.txn.get(chai_id.encode("ascii"), db=self.ids)
        return data.decode("utf-8") if data else None

    def put_id(self, chai_id, subject):
        self.txn.put(chai_id.encode("ascii"), subject.encode("utf-8"), db=self.ids)

    def drop_id(self, chai_id):
        self.txn.delete(chai_id.encode("ascii"), db=self.ids)

    def meta(self):
        data = self.txn.get(META_KEY, db=self.meta_db)
        return json.loads(data) if data else {}

    def put_meta(self, meta):
        self.txn.put(META_KEY, _json(meta), db=self.meta_db)

    def count(self):
        return self.txn.stat(self.values)["entries"]


# --- the generator ------------------------------------------------------------------------------

class AiResults(ArtifactGenerator):
    """``{"generatorClass": "lux_pipeline.artifacts.ai.AiResults", "task":
    "links", "versions": [1], "files": ["ai_links.lmdb"]}`` and optionally
    ``chai`` (the machine setting holding the connection string, default
    ``LUX_CHAI_DSN``), ``valueSchema`` (a JSON Schema each value must meet)
    and ``processorClass`` (an `AiProcessor`: what the values do). The one
    file is the task's current values (module docstring)."""

    required_keys = ("task", "versions")
    optional_keys = {"chai": DEFAULT_SETTING, "valueSchema": None, "processorClass": None}
    # ``lux artifact --type NAME --read FILE``: a dump instead of chai (`DumpSource`)
    reads_file = ("a JSONL dump of chai's lux_results rows (.jsonl or .jsonl.gz), instead of "
                  "chai: the frozen final dump, or a copy for a machine that cannot reach chai")

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # the manifest entry's "from": what this make read (`ArtifactCache.make`)
        self.made_from = None
        self._validator = None
        self._processor = None

    # --- settings ---

    @property
    def task(self):
        return self.config.get("task")

    @property
    def versions(self):
        return list(self.config.get("versions") or [])

    @property
    def setting(self):
        return self.option("chai")

    def dsn(self):
        """The connection string the record's ``chai`` setting holds, or None."""
        value = os.environ.get(self.setting)
        if not value and self.setting == DEFAULT_SETTING:
            value = getattr(self.configs, "chai_dsn", None)
        return (value or "").strip() or None

    def open_chai(self, connect_timeout=30):
        """A `ChaiSource` for the task (not yet entered)."""
        dsn = self.dsn()
        if not dsn:
            raise ArtifactError(f"artifact {self.name}: {self.setting} is not set: put chai's "
                                f"connection string in the .env as {self.setting}")
        return ChaiSource(dsn, self.task, connect_timeout=connect_timeout)

    def value_schema(self):
        """The record's ``valueSchema``, else its processor's `value_schema`."""
        schema = self.config.get("valueSchema")
        if schema is None:
            proc = self.processor()
            schema = getattr(proc, "value_schema", None) if proc is not None else None
        return schema

    def basis(self):
        """What the values were taken on: a change means a full pull."""
        return {"task": self.task, "versions": self.versions, "valueSchema": self.value_schema()}

    def validator(self):
        schema = self.value_schema()
        if not schema:
            return None
        if self._validator is None:
            from jsonschema import Draft202012Validator, validators
            cls = validators.validator_for(schema, default=Draft202012Validator)
            self._validator = cls(schema)
        return self._validator

    def previous(self):
        """The artifact's published file, or None."""
        from .cache import ArtifactCache
        try:
            return ArtifactCache(self.configs).path(self.name)
        except ArtifactError:
            return None

    # --- the contract ---

    def problem(self, row):
        """``(reason, why)`` when `row` breaks the contract, else None. A row
        with no value is a problem only when it replaces nothing."""
        subject = row.get("subject")
        if not isinstance(subject, str) or not subject.startswith("http"):
            return ("subject_not_a_record", f"{subject!r} is not an http(s) URI")
        internal = getattr(self.configs, "internal_uri", None)
        if internal and subject.startswith(internal):
            return ("subject_is_yuid", f"{subject} is a LUX URI, not a source record's")
        canon = self.configs.canonicalize(subject)
        if canon is None:
            return ("subject_not_a_record", f"{subject} is in no configured source's namespace")
        if canon != subject:
            return ("subject_not_canonical", f"{subject} is not canonical: {canon}")
        if row.get("version") not in self.versions:
            return ("version", f"version {row.get('version')!r}, not one of {self.versions}")
        value = row.get("value")
        if value is None:
            if row.get("previous_id"):
                return None
            return ("empty", "successful with no value, and replacing nothing")
        v = self.validator()
        if v is not None:
            errors = sorted(v.iter_errors(value), key=lambda e: list(e.absolute_path))
            if errors:
                e = errors[0]
                at = "/".join(str(p) for p in e.absolute_path)
                return ("schema", f"{at + ': ' if at else ''}{e.message[:200]}")
        return None

    def _leave_out(self, state, row, reason, why):
        state["counts"][reason] = state["counts"].get(reason, 0) + 1
        if len(state["kept"]) < LEFT_OUT_KEPT:
            state["kept"].append({"origin": f"chai result {row.get('id')}",
                                  "problem": f"{reason}: {why}"})

    # --- making it ---

    def generate(self, out_dir):
        rel = (self.config.get("files") or [None])[0]
        if not rel or len(self.config.get("files")) != 1 or not rel.endswith(".lmdb"):
            raise ArtifactError(f"artifact {self.name}: AiResults writes one .lmdb file")
        path = self.out_path(out_dir, rel)
        previous = self.previous()
        meta = {}
        if previous:
            env = open_env(previous, readonly=True)
            try:
                meta = read_meta(env)
            finally:
                env.close()
        dump = self.params.get("file")
        why_full = None
        if dump:
            why_full = "read from a dump (--read)"
        elif self.params.get("full"):
            why_full = "asked for (--full)"
        elif (meta.get("dump") or {}).get("path"):
            # made from a dump: read it again, never chai, until --full
            dump = meta["dump"]["path"]
            if not os.path.isfile(dump):
                raise ArtifactError(f"artifact {self.name} was made from the dump {dump}, which is "
                                    f"gone: --read another dump, or --full to pull from chai")
            why_full = "made from a dump: read again"
        elif not previous:
            why_full = "never made"
        elif meta.get("basis") != self.basis():
            why_full = "its task, versions or valueSchema changed"
        elif not _parse(meta.get("clock")):
            why_full = "the file does not say when it was pulled"
        if dump:
            logger.info(f"artifact {self.name}: task {self.task} from the dump {dump}")
            stats = self.full_pull(path, DumpSource(dump, self.task), dump=dump)
        elif why_full:
            logger.info(f"artifact {self.name}: a full pull of task {self.task} ({why_full})")
            stats = self.full_pull(path, self.open_chai())
        else:
            logger.info(f"artifact {self.name}: updating from chai since the last pull")
            shutil.copyfile(previous, path)
            stats = self.update(path)
        self.left_out = stats.pop("left_out_rows")
        self.made_from = {"chai": None if dump else self.setting, "task": self.task,
                          "versions": self.versions, "why_full": why_full, **stats}
        return {rel: stats["subjects"]}

    def full_pull(self, path, source, dump=None):
        """Write every current row of the task `source` (a `ChaiSource`, or
        a `DumpSource` read from file `dump`) gives to a new file at `path`."""
        state = {"counts": {}, "kept": []}
        if os.path.exists(path):
            os.remove(path)
        dumped = {"path": os.path.abspath(dump), "md5": md5_file(dump)} if dump else None
        with source as chai:
            clock = chai.clock
            rows = chai.current()
            batch = []
            totals = {"values": 0}
            writer = _Writer(path)
            # the first pass creates the databases
            writer.run(lambda w: None)

            def flush(w):
                for subject, values in batch:
                    held = w.get(subject)   # a subject split across batches
                    w.put(subject, held + values)
                    for v in values:
                        w.put_id(v["id"], subject)

            current, values = None, []
            for row in rows:
                if row.get("value") is None and row.get("previous_id"):
                    continue    # a retraction: nothing to add
                problem = self.problem(row)
                if problem:
                    self._leave_out(state, row, *problem)
                    continue
                if row["subject"] != current:
                    if current is not None:
                        batch.append((current, values))
                    current, values = row["subject"], []
                values.append({"id": row["id"], "value": row["value"]})
                totals["values"] += 1
                if len(batch) >= BATCH:
                    writer.run(flush)
                    batch = []
            if current is not None:
                batch.append((current, values))
            writer.run(flush)

        added = totals["values"]
        meta = {"task": self.task, "basis": self.basis(), "clock": _iso(clock),
                "full_at": _iso(clock), "values": added, "left_out": state["kept"],
                "left_out_counts": state["counts"]}
        if dumped:
            meta["dump"] = dumped
        subjects = writer.run(lambda w: (w.put_meta(meta), w.count())[1])
        logger.info(f"artifact {self.name}: {added:,} values for {subjects:,} records"
                    + (f", {sum(state['counts'].values()):,} rows left out" if state["counts"] else ""))
        out = {"pull": "full", "clock": _iso(clock), "since": None, "subjects": subjects,
               "values": added, "added": added, "dropped": 0,
               "left_out": dict(state["counts"]), "left_out_rows": list(state["kept"])}
        if dumped:
            out.update(file=dumped["path"], md5=dumped["md5"])
        return out

    def update(self, path):
        """Apply to the file at `path` (a copy of the published one) what
        chai made and rejected since its last pull."""
        env = open_env(path, readonly=True)
        try:
            meta = read_meta(env)
        finally:
            env.close()
        last = _parse(meta.get("clock"))
        since = last - OVERLAP
        with self.open_chai() as chai:
            clock = chai.clock
            changes = list(chai.changes(since))
            rejected = chai.rejected(since)

        def apply(w):
            stats = {"added": 0, "dropped": 0, "new_left_out": 0}
            # the earlier pulls' left out rows, kept until a full pull
            state = {"counts": dict(meta.get("left_out_counts") or {}),
                     "kept": list(meta.get("left_out") or [])}

            def drop(chai_id):
                subject = w.subject_of(chai_id)
                if subject is None:
                    return
                held = w.get(subject)
                kept = [v for v in held if v["id"] != chai_id]
                if len(kept) != len(held):
                    stats["dropped"] += 1
                w.put(subject, kept)
                w.drop_id(chai_id)

            for row in changes:
                if not row.get("was_successful"):
                    continue
                if row.get("previous_id"):
                    drop(row["previous_id"])
                problem = self.problem(row)
                if problem:
                    # one made before the last pull's clock (the overlap) was
                    # counted then, unless it was committed late: not again
                    made = row.get("created")
                    if made is None or made > last:
                        self._leave_out(state, row, *problem)
                        stats["new_left_out"] += 1
                    continue
                if row.get("value") is None:
                    continue    # a retraction
                if row.get("superseded") or row.get("rejected_at"):
                    continue    # not current now: its replacement or rejection is applied too
                if w.subject_of(row["id"]) is not None:
                    continue    # held already (the overlap)
                w.put(row["subject"], w.get(row["subject"]) + [{"id": row["id"],
                                                                 "value": row["value"]}])
                w.put_id(row["id"], row["subject"])
                stats["added"] += 1
            for chai_id in rejected:
                drop(chai_id)
            values = (meta.get("values") or 0) + stats["added"] - stats["dropped"]
            w.put_meta({**meta, "basis": self.basis(), "clock": _iso(clock), "values": values,
                        "left_out": state["kept"], "left_out_counts": state["counts"]})
            return stats, w.count(), values, state

        stats, subjects, values, state = _Writer(path).run(apply)
        new_left_out = stats.pop("new_left_out")
        logger.info(f"artifact {self.name}: {len(changes):,} rows and {len(rejected):,} rejections "
                    f"since {_iso(since)}: {stats['added']:,} added, {stats['dropped']:,} dropped"
                    + (f", {new_left_out:,} left out" if new_left_out else ""))
        return {"pull": "update", "clock": _iso(clock), "since": _iso(since),
                "subjects": subjects, "values": values, **stats,
                "left_out": state["counts"], "left_out_rows": state["kept"]}

    # --- staleness and checks ---

    def changed(self, entry):
        """chai has a row of the task, or a rejection, newer than the last
        pull's clock (the manifest entry's ``from``): a warning, so ``lux
        artifact --stale`` updates it. Says nothing when chai cannot be
        asked (no setting, not reachable). Made from a dump: the dump gone,
        or changed (by md5)."""
        made = (entry or {}).get("from") or {}
        if made.get("file"):
            if not os.path.isfile(made["file"]):
                return f"{made['file']}, the dump it was made from, is gone"
            if made.get("md5") and md5_file(made["file"]) != made["md5"]:
                return f"{made['file']}, the dump it was made from, changed since"
            return None
        clock = _parse(made.get("clock"))
        if clock is None or not self.dsn():
            return None
        try:
            with self.open_chai(connect_timeout=CHANGED_TIMEOUT) as chai:
                newer = chai.newer(clock)
        except Exception as e:
            logger.debug(f"artifact {self.name}: chai not asked: {type(e).__name__}: {e}")
            return None
        return f"chai has results of task {self.task} since its last pull" if newer else None

    def blocker_steps(self):
        """No connection string, unless it was made from a dump still there
        (read again without chai)."""
        if self.dsn():
            return []
        from .cache import ArtifactCache
        try:
            made = (ArtifactCache(self.configs).entry(self.name) or {}).get("from") or {}
        except Exception:
            made = {}
        if made.get("file") and os.path.isfile(made["file"]):
            return []
        return [(f"{self.setting} is not set",
                 f"put chai's connection string in the .env as {self.setting}, or make it from "
                 f"a dump of chai's lux_results rows: lux artifact --type {self.name} --read FILE")]

    @classmethod
    def record_problems(cls, record):
        problems = []
        task = record.get("task")
        if task is not None and (not isinstance(task, str) or not TASK_PATTERN.match(task)):
            problems.append(f"task {task!r}: lower case letters, digits and _ only")
        versions = record.get("versions")
        if versions is not None and (not isinstance(versions, list) or not versions or not all(
                isinstance(v, int) and not isinstance(v, bool) for v in versions)):
            problems.append("versions: a list of whole numbers, the value versions it takes")
        setting = record.get("chai")
        if setting is not None and (not isinstance(setting, str) or not setting.startswith("LUX_")):
            problems.append(f"chai {setting!r}: the name of a LUX_ variable holding the connection "
                            f"string (only LUX_ variables are read from a .env)")
        schema = record.get("valueSchema")
        if schema is not None:
            if not isinstance(schema, dict):
                problems.append("valueSchema: a JSON Schema object")
            else:
                from jsonschema import Draft202012Validator, exceptions, validators
                try:
                    validators.validator_for(schema, default=Draft202012Validator).check_schema(schema)
                except exceptions.SchemaError as e:
                    problems.append(f"valueSchema is not a JSON Schema: {e.message}")
        files = record.get("files") or []
        files = [files] if isinstance(files, str) else files
        if len(files) != 1 or not str(files[0]).endswith(".lmdb"):
            problems.append("files: one .lmdb file")
        proc = cls.processor_class(record)
        if proc is not None:
            for k in proc.required_keys:
                if record.get(k) in (None, "", [], {}):
                    problems.append(f"{k} is required by {proc.__name__}")
            problems.extend(proc.record_problems(record))
        return problems

    @staticmethod
    def processor_class(record):
        """The record's processor class, or None (also when it cannot be
        imported: the *Class check says so)."""
        path = record.get("processorClass")
        if not path:
            return None
        from lux_pipeline.config import resolve_object
        obj, error, _ = resolve_object(path)
        return obj if not error and isinstance(obj, type) else None

    @classmethod
    def extra_keys(cls, record):
        """The record keys its processor reads (``lux config check`` does not
        call them typos)."""
        proc = cls.processor_class(record)
        return (*proc.required_keys, *proc.optional_keys) if proc is not None else ()

    # --- what the values do ---

    def processor(self):
        """The record's `AiProcessor`, or None."""
        path = self.config.get("processorClass")
        if not path:
            return None
        if self._processor is None:
            from lux_pipeline.config import importObject
            self._processor = importObject(path)(self.config, self.configs)
        return self._processor

    def _from_processor(self, method, files):
        proc = self.processor()
        if proc is None:
            return ()
        store = AiStore(next(iter(files.values())))
        try:
            yield from getattr(proc, method)(store)
        finally:
            store.close()

    def judgments(self, files):
        return self._from_processor("judgments", files)

    def fix_rows(self, files):
        return self._from_processor("fix_rows", files)

    def table_rows(self, files):
        return self._from_processor("table_rows", files)

    def pairs(self, files):
        return self._from_processor("pairs", files)


class AiProcessor:
    """What an AI artifact's values do (docs/ai-artifacts.md, "Processors").
    `record` is the artifact's record (a threshold a processor needs is a
    key of it: `required_keys`, `optional_keys`, `option`). A processor
    feeding a store implements the member methods the store calls, each
    given the `AiStore` and walking it with `items`; the defaults give
    nothing. `value_schema` is the JSON Schema of the values it reads,
    checked as they are pulled unless the record has its own
    ``valueSchema``."""

    required_keys = ()
    optional_keys = {}
    value_schema = None

    def __init__(self, record, configs):
        self.record = record
        self.configs = configs
        self.name = record.get("name")

    def option(self, key):
        """The record's value for `key`, else the processor's default."""
        value = self.record.get(key)
        return self.optional_keys.get(key) if value is None else value

    @classmethod
    def record_problems(cls, record):
        """What ``lux config check`` should say of the processor's own keys."""
        return []

    def combine(self, subject, values):
        """What to use for `subject` from its current values (``[{"id",
        "value"}]``, in the order chai made them). Default: all of them."""
        return values

    def items(self, store):
        """``(subject, combined)`` for every subject, `combine` deciding."""
        for subject, values in store.items():
            combined = self.combine(subject, values)
            if combined:
                yield subject, combined

    def origin(self, value):
        """A store entry's origin for one value: the artifact and the chai id."""
        return {"artifact": self.name, "id": value.get("id")}

    def judgments(self, store):
        return ()

    def fix_rows(self, store):
        return ()

    def table_rows(self, store):
        return ()

    def pairs(self, store):
        return ()


def at_confidence(values, floor):
    """`values` (``[{"id", "value"}]``) less those whose value's
    ``confidence`` is below `floor`; one with no ``confidence``, or any
    when `floor` is None, is kept. A processor's ``minConfidence``."""
    if floor is None:
        return list(values)
    return [v for v in values
            if (c := (v.get("value") or {}).get("confidence")) is None or c >= floor]


def min_confidence_problems(record):
    """`lux config check`'s word on a record's ``minConfidence``."""
    floor = record.get("minConfidence")
    if floor is not None and (isinstance(floor, bool) or not isinstance(floor, (int, float))):
        return [f"minConfidence {floor!r}: a number"]
    return []


# --- reading them -------------------------------------------------------------------------------

_OPENED = {}


def ai_artifacts(configs):
    """``{name: record}`` of the configured artifacts made by `AiResults`
    (or a subclass)."""
    from .cache import generator_path
    from lux_pipeline.config import resolve_object
    out = {}
    for name, rec in (getattr(configs, "artifacts", None) or {}).items():
        path = generator_path(rec) or ""
        if not path.endswith("AiResults"):
            obj, error, _ = resolve_object(path)
            if error or not isinstance(obj, type) or not issubclass(obj, AiResults):
                continue
        out[name] = rec
    return out


def ai_store(configs, name):
    """The `AiStore` of AI artifact `name` as made, opened once per process
    (again when the file changes), or None when it is not made."""
    from .stores.base import opened_store
    files = (getattr(configs, "artifacts", None) or {}).get(name, {}).get("files") or []
    if not files:
        return None
    return opened_store(configs, name, files[0], AiStore, _OPENED,
                        f"no artifact record {name}")


def values_for(configs, uris):
    """``[{"artifact", "uri", "values"}]``: every AI artifact's values for
    each of `uris` (canonical), the artifacts in name order."""
    out = []
    for name in sorted(ai_artifacts(configs)):
        store = ai_store(configs, name)
        if store is None:
            continue
        found = store.get_many(uris)
        out += [{"artifact": name, "uri": u, "values": found[u]} for u in uris if u in found]
    return out


def describe(value, width=160):
    """One AI value as a line: its chai id and the value's JSON, cut short."""
    text = json.dumps(value.get("value"), ensure_ascii=False, sort_keys=True)
    if len(text) > width:
        text = text[:width - 1] + "…"
    return f"{value.get('id')}: {text}"
